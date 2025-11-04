# -*- coding: utf-8 -*-
"""
Router service for online anomaly detection over IPDR-like events.

Architecture
------------
- Ingests JSON records from a Kafka/Redpanda topic (via QuixStreams `Application`).
- Builds basic rate features from raw columns (duration, bytes up/down, packet counts).
- Two detection modes:
  1) "per_combo_duration": detect anomalies per (srcintf, dstintf, service) combo using IF + LOF.
  2) "vector": build a numeric/categorical feature matrix and run IF + LOF over the whole batch.
- Routes each processed record to either the "normal" or "anomaly" topic.

Config (config.ini)
-------------------
[kafka]
bootstrap   = redpanda:9092
in_topic    = raw_data
out_normal  = normal
out_anom    = anomaly

[router]
mode               = per_combo_duration   ; or "vector"
consumer_group     = router-group
batch              = 50
idle_flush_sec     = 2.0
contamination      = 0.01
random_state       = 42
min_rows_per_combo = 5

[schema]
; required/expected column names in incoming JSON payloads
duration_col   = duration
bytes_up_col   = sent_mega_byte
bytes_dn_col   = rcvd_mega_byte
src_col        = srcintf
dst_col        = dstintf
service_col    = service
service_split  = true
service_split_sep  = /
service_split_part = 0

; for vector mode (optional)
numeric_extra     =
categorical_spec  =

Notes
-----
- This file intentionally keeps the original logic; only docstrings and English comments were added.
- If your payload lacks "sentpkt"/"rcvdpkt" or they are non-numeric, `build_rates`'s final dropna may filter out rows.
"""

import json, os
import numpy as np
import pandas as pd
from configparser import ConfigParser
from quixstreams import Application
from typing import List, Tuple, Optional
from sklearn.ensemble import IsolationForest
from sklearn.neighbors import LocalOutlierFactor
from sklearn.feature_extraction import FeatureHasher
import time


# ---------------- Common: rate builder ----------------
def build_rates(df: pd.DataFrame, cfg: ConfigParser) -> pd.DataFrame:
    """
    Build simple per-record rate features from raw columns.

    Expected schema keys (from [schema] section):
    - duration_col: numeric duration for the flow/session (already in seconds; no unit conversion here)
    - bytes_up_col: numeric uploaded amount (already the "rate numerator" expected by your logic)
    - bytes_dn_col: numeric downloaded amount (same note as above)
    - sentpkt, rcvdpkt: packet counters (optional but required by the final dropna below)

    Returns
    -------
    pd.DataFrame
        Copy of the input with added columns:
        - duration         (float): duration in seconds (NaN if invalid/non-positive)
        - ul_kbps          (float): computed as UP / duration    (naming kept from original code)
        - dl_kbps          (float): computed as DN / duration
      Rows with NaN/invalid values in required columns are dropped.

    Notes
    -----
    - The original code assumes your "UP" and "DN" fields already represent throughput numerators
      compatible with `ul_kbps = UP / duration` and `dl_kbps = DN / duration`. No unit conversion
      is performed here by design to keep exact behavior.
    - The final `dropna` includes "sentpkt" and "rcvdpkt". If your payload does not provide them
      (or they are strings like "\\N"), all rows may be dropped.
    """
    s = cfg["schema"]
    TS_S = s.get("ts_start_col", fallback="window_start")
    TS_E = s.get("ts_end_col",   fallback="window_end")
    DUR  = s.get("duration_col", fallback="duration")
    UP   = s.get("bytes_up_col", fallback="sent_mega_byte")
    DN   = s.get("bytes_dn_col", fallback="rcvd_mega_byte")
    SP   = s.get("sentpkt",      fallback="sentpkt")
    RP   = s.get("rcvdpkt",      fallback="rcvdpkt")

    duration_sec = None

    # NOTE: Start/End timestamp based duration was intentionally disabled in the original code.
    # If you want to re-enable it, uncomment the block below and ensure units/format are correct.
    # if TS_S in df.columns and TS_E in df.columns:
    #     st = pd.to_datetime(df[TS_S], errors="coerce")
    #     en = pd.to_datetime(df[TS_E], errors="coerce")
    #     duration_sec = (en - st).dt.total_seconds()

    # Use explicit duration column when available.
    if DUR in df.columns:
        dur = pd.to_numeric(df[DUR], errors="coerce")
        duration_sec = dur if duration_sec is None else duration_sec.fillna(dur)

    out = df.copy()
    out["duration"] = duration_sec
    out[UP] = pd.to_numeric(out.get(UP, np.nan), errors="coerce")
    out[DN] = pd.to_numeric(out.get(DN, np.nan), errors="coerce")

    # Non-positive durations are invalid for rate computation.
    out.loc[out["duration"] <= 0, "duration"] = np.nan

    # IMPORTANT: naming 'ul_kbps'/'dl_kbps' is kept to match downstream code,
    # even though the division here uses original numerators without unit conversion.
    out["ul_kbps"] = (out[UP]) / out["duration"]
    out["dl_kbps"] = (out[DN]) / out["duration"]

    # Keep original behavior: require duration, ul_kbps, dl_kbps, and packet counters.
    return out.dropna(subset=["duration", "ul_kbps", "dl_kbps", "sentpkt", "rcvdpkt"])


# ----------------- Common : Normalize Service Columns ---------------------
def normalize_keys(df: pd.DataFrame, cfg: ConfigParser) -> pd.DataFrame:
    """
    Normalize string-like key columns and derive a base "service" token.

    Parameters
    ----------
    df : pd.DataFrame
        Raw input records.
    cfg : ConfigParser
        Loaded config with [schema] section.

    [schema] keys:
    - src_col, dst_col, service_col : original column names (default: srcintf, dstintf, service)
    - service_split (bool)          : whether to split the service string
    - service_split_sep (str)       : delimiter used to split (default '/')
    - service_split_part (int)      : which part to keep after split (default 0)

    Returns
    -------
    pd.DataFrame
        Copy of the input with:
        - "srcintf" and "dstintf" normalized (lowercased/trimmed)
        - "service" normalized; optionally split on the delimiter and first part kept
    """
    s = cfg["schema"]

    src_col = s.get("src_col", fallback="srcintf").strip()
    dst_col = s.get("dst_col", fallback="dstintf").strip()
    svc_col = s.get("service_col", fallback="service").strip()

    svc_split     = s.getboolean("service_split", fallback=True)
    svc_split_sep = s.get("service_split_sep", fallback="/")
    svc_split_part= s.getint("service_split_part", fallback=0)

    out = df.copy()

    # Light normalization: str/trim/lower on the three key columns (when present).
    for c in [src_col, dst_col, svc_col]:
        if c in out.columns:
            out[c] = out[c].astype(str).str.strip().str.lower()

    # Fill normalized columns with empty string where missing.
    out["srcintf"] = out.get(src_col, pd.Series(index=out.index, dtype="object")).fillna("").astype(str)
    out["dstintf"] = out.get(dst_col, pd.Series(index=out.index, dtype="object")).fillna("").astype(str)

    # Build a base "service" token: split on first delimiter and take specified part.
    svc_series = out.get(svc_col, pd.Series(index=out.index, dtype="object")).fillna("").astype(str)
    if svc_split and svc_split_sep:
        parts = svc_series.str.split(svc_split_sep, n=1, expand=True)
        svc_base = parts[svc_split_part].fillna("")
    else:
        svc_base = svc_series

    out["service"] = svc_base
    return out


# --------------------------- Combo Algorithm Per 3 Columns ----------------------------
def detect_per_combo_simple(df: pd.DataFrame,
                            contamination: float,
                            random_state: int,
                            min_rows: int) -> pd.DataFrame:
    """
    Run IF + LOF detection independently per (srcintf, dstintf, service) combination.

    Strategy
    --------
    - Group the batch by (srcintf, dstintf, service).
    - For each group with at least `min_rows` records:
        * Build a purely numeric matrix: [duration, ul_kbps, dl_kbps, sentpkt, rcvdpkt].
        * Fit IsolationForest and LOF (with adaptive n_neighbors) and mark anomalies
          when BOTH models predict -1.
    - For small groups (< min_rows), mark all as normal.

    Parameters
    ----------
    df : pd.DataFrame
        Input with numeric columns already prepared by `build_rates` and normalized keys by `normalize_keys`.
    contamination : float
        Expected fraction of anomalies (both IF & LOF use it).
    random_state : int
        Seed for reproducibility in IsolationForest.
    min_rows : int
        Minimal group size to run the two models; otherwise group is considered normal.

    Returns
    -------
    pd.DataFrame
        Same rows with additional columns: iso_pred, lof_pred, final_consensus (bool).
    """
    key_cols = ["srcintf", "dstintf", "service"]
    all_rows = []

    for key, grp in df.groupby(key_cols, dropna=False):
        df_combo = grp.copy()

        n = len(df_combo)
        if n < max(5, min_rows):
            # Too few samples: skip modeling; mark as normal.
            df_combo["iso_pred"] = 1
            df_combo["lof_pred"] = 1
            df_combo["final_consensus"] = False
            all_rows.append(df_combo)
            continue

        # Purely numeric features (as floats).
        X = df_combo[["duration", "ul_kbps", "dl_kbps", "sentpkt", "rcvdpkt"]].astype(float).values

        # IsolationForest (global density/structure)
        iso = IsolationForest(contamination=contamination, random_state=random_state)
        iso_pred = iso.fit_predict(X)

        # LOF (local neighborhood structure), with adaptive k
        nn = min(35, max(10, int(0.15 * n)))
        nn = min(nn, n - 1)
        if nn >= 2:
            lof = LocalOutlierFactor(n_neighbors=nn, contamination=contamination)
            lof_pred = lof.fit_predict(X)
        else:
            # If we cannot pick at least 2 neighbors, skip LOF and mark all normal there.
            lof_pred = np.ones(n, dtype=int)

        df_combo["iso_pred"] = iso_pred
        df_combo["lof_pred"] = lof_pred
        df_combo["final_consensus"] = (df_combo["iso_pred"] == -1) & (df_combo["lof_pred"] == -1)

        all_rows.append(df_combo)

    return pd.concat(all_rows, ignore_index=True) if all_rows else pd.DataFrame()


# ---------------- Vector-mode helpers ----------------
def _parse_categorical_spec(spec_str: str) -> List[Tuple[str, str, Optional[int]]]:
    """
    Parse a categorical spec string like:
      "srcintf:onehot:60, dstintf:onehot:80, service:hash:256"

    Returns a list of tuples: (col_name, strategy, param) where:
      - strategy in {"onehot", "hash"}
      - param = max_uniques for onehot, or n_features for hash (can be None)
    """
    out = []
    if not spec_str:
        return out
    for token in spec_str.split(","):
        t = token.strip()
        if not t:
            continue
        parts = [p.strip() for p in t.split(":")]
        if len(parts) == 1:
            col, strat, par = parts[0], "onehot", None
        elif len(parts) == 2:
            col, strat, par = parts[0], parts[1].lower(), None
        else:
            col, strat, par = parts[0], parts[1].lower(), parts[2]
        try:
            par = int(par) if par is not None else None
        except Exception:
            par = None
        out.append((col, strat, par))
    return out


# ----------------------- Function Needed for Vector Algorithm --------------------------
def _encode_onehot(df: pd.DataFrame, col: str, max_uniques: Optional[int] = None) -> np.ndarray:
    """
    One-hot encode `col` with optional cap on unique categories.
    Categories outside top-N will be mapped to "__OTHER__".
    """
    s = df[col].fillna("__NA__").astype(str)
    if max_uniques is not None and s.nunique(dropna=False) > max_uniques:
        top = s.value_counts().index[:max_uniques]
        s = s.where(s.isin(top), "__OTHER__")
    D = pd.get_dummies(s, prefix=col, drop_first=False)
    return D.values


def _encode_hash(df: pd.DataFrame, col: str, n_features: int = 64) -> np.ndarray:
    """
    Feature-hash a single string column into a fixed-size numeric vector.
    """
    rows = [{f"{col}={str(v)}": 1} for v in df[col].fillna("__NA__").astype(str)]
    hasher = FeatureHasher(n_features=n_features, input_type="dict", alternate_sign=False)
    return hasher.transform(rows).toarray()


def build_feature_matrix(df_feat: pd.DataFrame, cfg: ConfigParser) -> np.ndarray:
    """
    Build a combined feature matrix for the 'vector' mode:
    - numeric block: ["duration", "ul_kbps", "dl_kbps", "sentpkt", "rcvdpkt"] plus any `numeric_extra`
    - categorical blocks: according to [schema].categorical_spec (onehot/hash)

    Returns
    -------
    np.ndarray
        2D array (n_samples, n_features) ready for scikit-learn models.
    """
    base_num = ["duration", "ul_kbps", "dl_kbps", "sentpkt", "rcvdpkt"]
    extra_num = [c.strip() for c in cfg["schema"].get("numeric_extra", fallback="").split(",") if c.strip()]
    use_num = base_num + extra_num

    # Coerce numeric columns; replace missing with 0s (simple robust default).
    for c in use_num:
        df_feat[c] = pd.to_numeric(df_feat.get(c), errors="coerce")
    X_num = df_feat[use_num].astype(float).fillna(0.0).values

    # Optionally append categorical encodings.
    spec = _parse_categorical_spec(cfg["schema"].get("categorical_spec", fallback=""))
    if not spec:
        return X_num

    blocks = [X_num]
    for col, strat, par in spec:
        if col not in df_feat.columns:
            continue
        if strat == "onehot":
            Xc = _encode_onehot(df_feat, col, max_uniques=par)
        elif strat == "hash":
            Xc = _encode_hash(df_feat, col, n_features=(par if par else 64))
        else:
            continue
        blocks.append(Xc)

    return np.hstack(blocks) if len(blocks) > 1 else X_num


# ---------------- Detectors (Strategy classes) ----------------
class BaseDetector:
    """Abstract detector interface."""
    def detect(self, df_raw: pd.DataFrame) -> pd.DataFrame:
        """
        Run detection on a raw batch and return annotated DataFrame.
        Must be implemented by subclasses.
        """
        raise NotImplementedError


class DetectorVectorIFLOF(BaseDetector):
    """
    Vector-mode detector that:
      1) Normalizes key columns.
      2) Builds rate features.
      3) Builds a numeric/categorical feature matrix.
      4) Runs IsolationForest + LOF and marks anomalies by consensus.
    """
    def __init__(self, cfg: ConfigParser):
        self.cfg = cfg

    def detect(self, df_raw: pd.DataFrame) -> pd.DataFrame:
        """
        Parameters
        ----------
        df_raw : pd.DataFrame
            Raw input batch as DataFrame (created from buffered JSON messages).

        Returns
        -------
        pd.DataFrame
            Same rows with ['iso_pred','lof_pred','final_consensus'] added.
        """
        s = self.cfg["schema"]
        r = self.cfg["router"]
        TS_S = s.get("ts_start_col","window_start")
        TS_E = s.get("ts_end_col","window_end")
        DUR  = s.get("duration_col","duration")
        UP   = s.get("bytes_up_col","sent_mega_byte")
        DN   = s.get("bytes_dn_col","rcvd_mega_byte")

        CONT  = r.getfloat("contamination", 0.01)
        RAND  = r.getint("random_state", 42)
        MINN  = r.getint("min_for_model", 3)

        # 1) Normalize string keys (srcintf/dstintf/service).
        df0 = normalize_keys(df_raw, self.cfg)

        # 2) Build rates (duration, ul_kbps, dl_kbps, etc.).
        df1 = build_rates(df0, self.cfg)
        if len(df1) < MINN:
            # Not enough rows to model → return empty to skip routing this batch.
            return pd.DataFrame()

        # 3) Build feature matrix (numeric + optional categorical encodings).
        X = build_feature_matrix(df1, self.cfg)

        # 4) Models: IsolationForest + LOF (with adaptive neighbors).
        iso = IsolationForest(contamination=CONT, random_state=RAND)
        iso_pred = iso.fit_predict(X)

        n = len(df1)
        lof_pred = np.ones(n, dtype=int)
        if n >= max(3, MINN):
            nn = min(35, max(10, int(0.15 * n)))
            nn = min(nn, n-1)
            if nn >= 2:
                lof = LocalOutlierFactor(n_neighbors=nn, contamination=CONT)
                lof_pred = lof.fit_predict(X)

        # 5) Consensus: both models must agree on -1 to mark anomaly.
        out = df1.copy()
        out["iso_pred"] = iso_pred
        out["lof_pred"] = lof_pred
        out["final_consensus"] = (out["iso_pred"] == -1) & (out["lof_pred"] == -1)
        return out


# ---------------- Router orchestrator ----------------
class RouterApp:
    """
    Orchestrates:
    - Kafka/Redpanda consumer/producer (via QuixStreams `Application`)
    - Batch buffering/flushing
    - Detection (mode-dependent)
    - Routing to output topics
    """
    def __init__(self, cfg_path: str = "config/config.ini"):
        """
        Parameters
        ----------
        cfg_path : str
            Path to INI config file.
        """
        self.cfg = ConfigParser()
        self.cfg.read(cfg_path)
        self.detector = DetectorVectorIFLOF(self.cfg)

        # Kafka/Redpanda topics
        k = self.cfg["kafka"]
        self.BOOT = k.get("bootstrap", "redpanda:9092")
        self.RAW  = k.get("in_topic",  "raw_data")
        self.OUTN = k.get("out_normal","normal")
        self.OUTA = k.get("out_anom",  "anomaly")

        # Router tuning
        r = self.cfg["router"]
        self.MODE  = r.get("mode", "per_combo_duration").strip().lower()
        self.BATCH = r.getint("batch", 50)
        self.IDLE  = r.getfloat("idle_flush_sec", 2.0)
        self.CONT  = r.getfloat("contamination", 0.01)
        self.RAND  = r.getint("random_state", 42)
        self.MINR  = r.getint("min_rows_per_combo", 5)

        # QuixStreams application & topics
        self.app = Application(
            broker_address=self.BOOT,
            consumer_group=r.get("consumer_group", "router-group"),
            auto_offset_reset="earliest",
        )
        self.in_topic  = self.app.topic(self.RAW)
        self.out_norm  = self.app.topic(self.OUTN)
        self.out_anom  = self.app.topic(self.OUTA)

        self.consumer = self.app.get_consumer()
        self.producer = self.app.get_producer()
        self.consumer.subscribe([self.in_topic.name])

    def _process_batch(self, df_raw: pd.DataFrame) -> pd.DataFrame:
        """
        Apply the selected detection mode on the buffered batch.

        Returns
        -------
        pd.DataFrame
            Annotated rows; empty DataFrame means "nothing to publish" for this batch.
        """
        if self.MODE == "per_combo_duration":
            df0 = normalize_keys(df_raw, self.cfg)
            df1 = build_rates(df0, self.cfg)
            if df1.empty:
                return df1
            return detect_per_combo_simple(
                df1,
                contamination=self.CONT,
                random_state=self.RAND,
                min_rows=self.MINR
            )

        elif self.MODE == "vector":
            return self.detector.detect(df_raw)

        else:
            # Unknown mode → fall back to per_combo_duration
            print(f"⚠️ unknown mode={self.MODE}; fallback to per_combo_duration")
            df0 = normalize_keys(df_raw, self.cfg)
            df1 = build_rates(df0, self.cfg)
            if df1.empty:
                return df1
            return detect_per_combo_simple(
                df1,
                contamination=self.CONT,
                random_state=self.RAND,
                min_rows=self.MINR
            )

    def run(self) -> None:
        """
        Main event loop:
        - Polls messages into a buffer.
        - Flushes when buffer >= BATCH (NOTE: no time-based flush in this version).
        - Processes batch and publishes each row with `final_consensus`
          → anomaly topic when True, else normal topic.
        """
        print(f"🚀 Router(mode={self.MODE}) in={self.RAW} out=({self.OUTN},{self.OUTA}) bootstrap={self.BOOT}")
        buffer, last_flush = [], time.monotonic()

        try:
            while True:
                msgs = self.consumer.consume(num_messages=200, timeout=1.0)
                now = time.monotonic()

                if msgs:
                    for msg in msgs:
                        # Skip empty/errored messages
                        if msg is None or msg.error():
                            continue
                        val = msg.value()
                        if not val:
                            continue
                        # Ignore non-JSON payloads silently (original behavior)
                        try:
                            payload = json.loads(val.decode("utf-8"))
                        except Exception:
                            continue
                        buffer.append(payload)

                # Flush strictly by batch size (to keep original behavior).
                if (len(buffer) >= self.BATCH) and len(buffer) > 0:
                    df_raw = pd.DataFrame(buffer)
                    buffer.clear()
                    last_flush = now

                    res = self._process_batch(df_raw)
                    if res is None or res.empty:
                        continue

                    # Publish each annotated record to its destination topic
                    for rec in res.to_dict(orient="records"):
                        out_t = self.out_anom if rec.get("final_consensus") else self.out_norm
                        self.producer.produce(out_t.name, json.dumps(rec, default=str).encode("utf-8"))
                    self.producer.flush()

                    good = int((~res["final_consensus"]).sum())
                    bad  = int(res["final_consensus"].sum())
                    print(f"✅ batch published: anomaly={bad} normal={good} rows={len(res)}")

        except KeyboardInterrupt:
            print("👋 stopping router...")
        finally:
            # Best-effort close; swallow errors to keep shutdown clean.
            try:
                self.consumer.close()
            except:
                pass


def main() -> None:
    """
    Entrypoint: read config path from APP_CONFIG env (default 'config/config.ini')
    and run the Router.
    """
    cfg_path = os.environ.get("APP_CONFIG", "config/config.ini")
    RouterApp(cfg_path).run()


if __name__ == "__main__":
    main()