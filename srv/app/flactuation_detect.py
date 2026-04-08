# -*- coding: utf-8 -*-
"""
Router service for streaming anomaly detection over IPDR-like events.

Architecture
------------
- Consumes JSON records from a Kafka/Redpanda topic using QuixStreams `Application`.
- Builds simple rate features from raw columns (duration, up/down amounts, packet counts).
- Two detection modes are supported (select via [router].mode):
  1) "per_combo_duration": run IF + LOF independently per (srcintf, dstintf, service) combo.
  2) "vector": build a feature matrix (numeric + optional categorical encodings) and run IF + LOF.
- Each processed record is routed to either the "normal" or the "anomaly" topic.
- Logging is handled by loguru (configured via [debug] section).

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
idle_flush_sec     = 2.0                  ; (kept for compatibility; current run flushes by batch size)
contamination      = 0.01
random_state       = 42
min_rows_per_combo = 5

[schema]
duration_col   = duration
bytes_up_col   = sent_mega_byte
bytes_dn_col   = rcvd_mega_byte
sentpkt        = sentpkt
rcvdpkt        = rcvdpkt
src_col        = srcintf
dst_col        = dstintf
service_col    = service
service_split        = true
service_split_sep    = /
service_split_part   = 0
numeric_extra   =
categorical_spec =    ; e.g. "srcintf:onehot:60, dstintf:onehot:80, service:hash:256"

[debug]
log_level = INFO
log_json  = false
log_dir   = /app/logs

Notes
-----
- The 'ul_mbps' / 'dl_mbps' naming is preserved to match downstream code, although the current
  formula is "numerator / duration" with no extra unit conversion (same as your original logic).
- The final dropna in `build_rates` requires packet columns (sentpkt, rcvdpkt). If your payloads
  lack them (or they are non-numeric), rows will be dropped.
"""
import json
import os
import uuid
import time
import numpy as np
import pandas as pd
from configparser import ConfigParser
from quixstreams import Application
from typing import List, Tuple, Optional
from sklearn.ensemble import IsolationForest
from sklearn.neighbors import LocalOutlierFactor
from sklearn.feature_extraction import FeatureHasher
from logging_setup import setup_logger
from loguru import logger

# ---------------- Common: rate builder ----------------
# (Duplicate imports kept to preserve original structure/behavior)
from configparser import ConfigParser
import numpy as np
import pandas as pd


def build_rates(df: pd.DataFrame, cfg: ConfigParser) -> pd.DataFrame:
    """
    Build per-record rate features from raw columns.

    Expected schema keys (from [schema]):
    - duration_col: numeric duration (already the correct unit for your use-case)
    - bytes_up_col: numeric uploaded amount (numerator) used as 'ul_mbps' denominator-free
    - bytes_dn_col: numeric downloaded amount (numerator)
    - sentpkt, rcvdpkt: packet counters (required by final dropna)
    - ts_start_col / ts_end_col are present but timestamp-based duration is intentionally disabled here.

    Returns
    -------
    pd.DataFrame
        Input copy with added columns:
        - duration : float (NaN for non-positive/invalid)
        - ul_mbps  : float (UP / duration)
        - dl_mbps  : float (DN / duration)
      Rows with NaN in ["duration","ul_mbps","dl_mbps","sentpkt","rcvdpkt"] are dropped.

    Notes
    -----
    - Naming 'ul_mbps'/'dl_mbps' is kept for compatibility with existing downstream steps.
    - No unit conversions are performed to replicate the original behavior exactly.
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

    # Timestamp-based duration (disabled to preserve your current behavior):
    # if TS_S in df.columns and TS_E in df.columns:
    #     st = pd.to_datetime(df[TS_S], errors="coerce")
    #     en = pd.to_datetime(df[TS_E], errors="coerce")
    #     duration_sec = (en - st).dt.total_seconds()

    # Use duration column when present; if timestamp block was activated, this fills NaNs from DUR.
    if DUR in df.columns:
        dur = pd.to_numeric(df[DUR], errors="coerce")
        duration_sec = dur if duration_sec is None else duration_sec.fillna(dur)

    out = df.copy()
    out["duration"] = duration_sec
    out[UP] = pd.to_numeric(out.get(UP, np.nan), errors="coerce")
    out[DN] = pd.to_numeric(out.get(DN, np.nan), errors="coerce")

    # Non-positive duration can’t be used to compute rates.
    out.loc[out["duration"] <= 0, "duration"] = np.nan

    # Keep legacy naming; values are just numerator/duration per your current logic.
    out["ul_mbps"] = (out[UP]) / out["duration"]
    out["dl_mbps"] = (out[DN]) / out["duration"]

    # Require packet counters as well (matches your original dropna).
    return out.dropna(subset=["duration", "ul_mbps", "dl_mbps", "sentpkt", "rcvdpkt"])


# ----------------- Common : Normalize Service Columns ---------------------
def normalize_keys(df: pd.DataFrame, cfg: ConfigParser) -> pd.DataFrame:
    """
    Normalize key string columns and derive a base 'service' token.

    Parameters
    ----------
    df : pd.DataFrame
        Raw input batch.
    cfg : ConfigParser
        Loaded config with [schema] entries.

    Behavior
    --------
    - Normalize src_col, dst_col, service_col (trim/lower).
    - If service_split is enabled, split service string on the first delimiter and keep
      the configured part (e.g., keep before '/' to reduce cardinality).
    - Produce normalized columns: 'srcintf', 'dstintf', 'service'.
    """
    s = cfg["schema"]

    src_col = s.get("src_col", fallback="srcintf").strip()
    dst_col = s.get("dst_col", fallback="dstintf").strip()
    svc_col = s.get("service_col", fallback="service").strip()

    svc_split      = s.getboolean("service_split", fallback=True)
    svc_split_sep  = s.get("service_split_sep", fallback="/")
    svc_split_part = s.getint("service_split_part", fallback=0)

    out = df.copy()

    # Light normalization on source columns (if present)
    for c in [src_col, dst_col, svc_col]:
        if c in out.columns:
            out[c] = out[c].astype(str).str.strip().str.lower()

    # Create normalized columns with fallback to empty strings.
    out["srcintf"] = out.get(src_col, pd.Series(index=out.index, dtype="object")).fillna("").astype(str)
    out["dstintf"] = out.get(dst_col, pd.Series(index=out.index, dtype="object")).fillna("").astype(str)

    # Derive 'service' base token (optionally split by delimiter and keep the chosen part).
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
    Detect anomalies per (srcintf, dstintf, service) combination using IF + LOF.

    Strategy
    --------
    - Group by (srcintf, dstintf, service).
    - For groups with at least `min_rows`, build a numeric feature matrix:
      ['duration','ul_mbps','dl_mbps','sentpkt','rcvdpkt'] and run:
        * IsolationForest(contamination, random_state)
        * LocalOutlierFactor(contamination, adaptive n_neighbors)
      Mark anomaly only if BOTH models vote -1.
    - For small groups (< min_rows), mark all rows as normal.

    Returns
    -------
    pd.DataFrame with extra columns:
      ['iso_pred','lof_pred','final_consensus']
    """
    key_cols = ["srcintf", "dstintf", "service"]
    all_rows = []

    for key, grp in df.groupby(key_cols, dropna=False):
        df_combo = grp.copy()
        n = len(df_combo)

        # Small groups → skip modeling; everything normal.
        if n < max(5, min_rows):
            df_combo["iso_pred"] = 1
            df_combo["lof_pred"] = 1
            df_combo["final_consensus"] = False
            all_rows.append(df_combo)
            continue

        # Numeric-only features as float matrix.
        X = df_combo[["duration", "ul_mbps", "dl_mbps", "sentpkt", "rcvdpkt"]].astype(float).values

        # IsolationForest captures global structure
        iso = IsolationForest(contamination=contamination, random_state=random_state)
        iso_pred = iso.fit_predict(X)

        # LOF captures local neighborhood structure; adapt k to group size
        nn = min(35, max(10, int(0.15 * n)))
        nn = min(nn, n - 1)
        if nn >= 2:
            lof = LocalOutlierFactor(n_neighbors=nn, contamination=contamination)
            lof_pred = lof.fit_predict(X)
        else:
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

    Returns
    -------
    list[tuple]
        (col_name, strategy, param)
        - strategy in {"onehot", "hash"}
        - param is max_uniques for onehot or n_features for hash (or None)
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
    One-hot encode a string column with an optional cap on unique categories.
    Categories outside top-N are mapped to "__OTHER__".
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
    Build the combined feature matrix for 'vector' mode.

    Numeric block
    -------------
    Base numeric columns:
        ["duration", "ul_mbps", "dl_mbps", "sentpkt", "rcvdpkt"]
    Optionally extend with [schema].numeric_extra (comma-separated list).

    Categorical block
    -----------------
    Encoded according to [schema].categorical_spec, e.g.:
        "srcintf:onehot:60, dstintf:onehot:80, service:hash:256"

    Returns
    -------
    np.ndarray
        2D array (n_samples, n_features)
    """
    base_num = ["duration", "ul_mbps", "dl_mbps", "sentpkt", "rcvdpkt"]
    extra_num = [c.strip() for c in cfg["schema"].get("numeric_extra", fallback="").split(",") if c.strip()]
    use_num = base_num + extra_num

    # Coerce numerics and fill missing with 0.0 for a robust baseline.
    for c in use_num:
        df_feat[c] = pd.to_numeric(df_feat.get(c), errors="coerce")
    X_num = df_feat[use_num].astype(float).fillna(0.0).values

    # Optional categorical encodings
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
        Run detection on a raw batch and return annotated rows.
        Must be implemented by subclasses.
        """
        raise NotImplementedError


class DetectorVectorIFLOF(BaseDetector):
    """
    Vector-mode detector pipeline:
      1) Normalize key columns (srcintf/dstintf/service).
      2) Build rate features (duration, ul_mbps, dl_mbps, packets).
      3) Build feature matrix (numeric + optional categorical).
      4) Run IF + LOF and flag anomalies when both vote -1.
    """
    def __init__(self, cfg: ConfigParser):
        self.cfg = cfg

    def detect(self, df_raw: pd.DataFrame) -> pd.DataFrame:
        """
        Parameters
        ----------
        df_raw : pd.DataFrame
            Raw input batch (from buffered JSON messages).

        Returns
        -------
        pd.DataFrame
            Same rows with columns ['iso_pred','lof_pred','final_consensus'].
            Empty DataFrame means "skip publish".
        """
        s = self.cfg["schema"]
        r = self.cfg["router"]
        TS_S = s.get("ts_start_col","window_start")
        TS_E = s.get("ts_end_col","window_end")
        DUR  = s.get("duration_col","duration")
        UP   = s.get("bytes_up_col","sent_mega_byte")
        DN   = s.get("bytes_dn_col","rcvd_mega_byte")

        CONT  = r.getfloat("contamination", 0.005)
        RAND  = r.getint("random_state", 42)
        MINN  = r.getint("min_for_model", 3)

        # Normalize key strings
        df0 = normalize_keys(df_raw, self.cfg)

        # Build rate features
        df1 = build_rates(df0, self.cfg)
        if len(df1) < MINN:
            return pd.DataFrame()

        # Feature matrix
        X = build_feature_matrix(df1, self.cfg)

        # IF + LOF (LOF with adaptive neighbors)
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

        # Consensus mark
        out = df1.copy()
        out["iso_pred"] = iso_pred
        out["lof_pred"] = lof_pred
        out["final_consensus"] = (out["iso_pred"] == -1) & (out["lof_pred"] == -1)
        return out

class DetectorPerComboWrapper(BaseDetector):
    def __init__(self, cfg: ConfigParser):
        self.cfg = cfg

    def detect(self, df_raw: pd.DataFrame) -> pd.DataFrame:
        df0 = normalize_keys(df_raw, self.cfg)
        df1 = build_rates(df0, self.cfg)
        if df1.empty:
            return pd.DataFrame()
        r = self.cfg["router"]
        cont = r.getfloat("contamination", 0.005)
        rand = r.getint("random_state", 42)
        min_rows = r.getint("min_rows_per_combo", 5)
        return detect_per_combo_simple(df1, contamination=cont, random_state=rand, min_rows=min_rows)



# ---------------- Router orchestrator ----------------
class RouterApp:
    """
    Orchestrates:
    - QuixStreams consumer/producer wiring
    - Batch buffering and flushing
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


        # detectors
        self.detector_vector = DetectorVectorIFLOF(self.cfg)
        self.detector_combo = DetectorPerComboWrapper(self.cfg)

        # Initialize structured logging (loguru)
        dbg = self.cfg["debug"] if "debug" in self.cfg else {}
        setup_logger(
            app_name="router",
            level=(dbg.get("log_level", "INFO") if dbg else "INFO"),
            logs_dir=(dbg.get("log_dir", "/logs") if dbg else "/logs"),
            json_mode=(dbg.getboolean("log_json", fallback=False) if dbg else False),
        )
        logger.info("Router starting with cfg {}", cfg_path)

        # Kafka/Redpanda topics and router tuning
        k = self.cfg["kafka"]
        self.BOOT = k.get("bootstrap", "redpanda:19092")
        self.RAW  = k.get("in_topic",  "raw_data")
        self.OUTN = k.get("out_normal","normal")
        self.OUTA = k.get("out_anom",  "anomaly")

        r = self.cfg["router"]
        self.MODE  = r.get("mode", "per_combo_duration").strip().lower()
        self.BATCH = r.getint("batch", 50)
        self.IDLE  = r.getfloat("idle_flush_sec", 2.0)  # kept for compatibility
        self.CONT  = r.getfloat("contamination", 0.005)
        self.RAND  = r.getint("random_state", 42)
        self.MINR  = r.getint("min_rows_per_combo", 5)
        # require both detectors to agree before publishing anomaly
        self.REQUIRE_BOTH = r.getboolean("require_both_detectors", fallback=True)
        # QuixStreams wiring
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
            Annotated rows (empty means "nothing to publish").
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
                min_rows=self.MINR,
            )

        elif self.MODE == "vector":
            return self.detector.detect(df_raw)

        else:
            # Unknown mode → fall back to per_combo_duration
            logger.warning(f"⚠️ unknown mode={self.MODE}; fallback to per_combo_duration")
            df0 = normalize_keys(df_raw, self.cfg)
            df1 = build_rates(df0, self.cfg)
            if df1.empty:
                return df1
            return detect_per_combo_simple(
                df1,
                contamination=self.CONT,
                random_state=self.RAND,
                min_rows=self.MINR,
            )

    def run(self) -> None:
        """
        Main event loop:
        - Polls messages in small bursts.
        - Flushes when buffer >= BATCH (time-based flush kept as param but unused here).
        - Processes batch and publishes each record to anomaly/normal topic based on
          'final_consensus'.
        """
        logger.info(f"🚀 Router(mode={self.MODE}) in={self.RAW} out=({self.OUTN},{self.OUTA}) bootstrap={self.BOOT}")
        buffer, last_flush = [], time.monotonic()

        try:
            while True:
                # Fetch up to 200 messages or return after 1s
                msgs = self.consumer.consume(num_messages=200, timeout=1.0)
                now = time.monotonic()

                if msgs:
                    for msg in msgs:
                        # Skip errored/empty messages
                        if msg is None or msg.error():
                            continue
                        val = msg.value()
                        if not val:
                            continue
                        # Decode JSON payloads only
                        try:
                            payload = json.loads(val.decode("utf-8"))
                        except Exception:
                            continue
                        buffer.append(payload)

                # Flush strictly by batch size (matches prior behavior)
                if (len(buffer) >= self.BATCH) and len(buffer) > 0:
                    # ensure deterministic id to join detector outputs
                    df_raw = pd.DataFrame(buffer)
                    buffer.clear()
                    last_flush = now

                    # Ensure every row has msg_id (so we can merge detector outputs reliably)
                    if "msg_id" not in df_raw.columns:
                        df_raw["msg_id"] = [str(uuid.uuid4()) for _ in range(len(df_raw))]
                    else:
                        # fill missing msg_id values
                        df_raw["msg_id"] = df_raw["msg_id"].fillna('').astype(str)
                        missing = df_raw["msg_id"] == ""
                        df_raw.loc[missing, "msg_id"] = [str(uuid.uuid4()) for _ in range(missing.sum())]

                    # run both detectors on the same raw dataframe (they internally normalize/build rates)
                    vec_res = self.detector_vector.detect(df_raw)
                    combo_res = self.detector_combo.detect(df_raw)

                    # If both detectors skipped, nothing to publish
                    if (vec_res is None or vec_res.empty) and (combo_res is None or combo_res.empty):
                        continue

                    # Publish annotated records to their destination topic
                    # Normalize results to include msg_id and prediction cols
                    vec_df = pd.DataFrame()
                    combo_df = pd.DataFrame()
                    if vec_res is not None and not vec_res.empty:
                        vec_df = vec_res[["msg_id", "iso_pred", "lof_pred"]].copy()
                        vec_df.rename(columns={"iso_pred": "iso_pred_vec", "lof_pred": "lof_pred_vec"}, inplace=True)
                    if combo_res is not None and not combo_res.empty:
                        combo_df = combo_res[["msg_id", "iso_pred", "lof_pred"]].copy()
                        combo_df.rename(columns={"iso_pred": "iso_pred_combo", "lof_pred": "lof_pred_combo"}, inplace=True)

                    # merge back to original df_raw (left join to keep all input rows)
                    merged = df_raw.merge(vec_df, on="msg_id", how="left").merge(combo_df, on="msg_id", how="left")

                    # derive boolean anomaly flags (NaN -> False)
                    merged["vec_anom"] = (merged.get("iso_pred_vec") == -1) & (merged.get("lof_pred_vec") == -1)
                    merged["combo_anom"] = (merged.get("iso_pred_combo") == -1) & (merged.get("lof_pred_combo") == -1)

                    if self.REQUIRE_BOTH:
                        merged["final_consensus"] = merged["vec_anom"].fillna(False) & merged["combo_anom"].fillna(False)
                    else:
                        merged["final_consensus"] = merged["vec_anom"].fillna(False) | merged["combo_anom"].fillna(False)

                    # publish annotated rows. keep message payload minimal if config asks (publish_fields)
                    KEEP = [s.strip() for s in self.cfg["router"].get("publish_fields", "").split(",") if s.strip()]
                    for rec in merged.to_dict(orient="records"):
                        # prepare outgoing payload (whitelist if set)
                        if KEEP:
                            pub = {k: rec.get(k) for k in KEEP}
                        else:
                            pub = rec

                        # ensure msg_id present (already ensured above)
                        msg_id = str(pub.get("msg_id") or rec.get("msg_id") or str(uuid.uuid4()))
                        pub["msg_id"] = msg_id

                        is_anom = bool(rec.get("final_consensus"))
                        out_t = self.out_anom if is_anom else self.out_norm

                        # tiny change: set key and JSON content-type headers so Console renders JSON
                        try:
                            self.producer.produce(
                                out_t.name,
                                value=json.dumps(pub, default=str).encode("utf-8"),
                                key=msg_id.encode("utf-8"),
                                headers=[("content-type", "application/json; charset=utf-8")],
                            )
                        except Exception:
                            # best-effort produce without headers if something goes wrong
                            self.producer.produce(out_t.name, json.dumps(pub, default=str).encode("utf-8"))

                    # flush once per batch
                    try:
                        self.producer.flush()
                    except Exception:
                        pass

                    good = int((~merged["final_consensus"]).sum())
                    bad = int(merged["final_consensus"].sum())
                    logger.success(f"✅ batch published: anomaly={bad} normal={good} rows={len(merged)}")

        except KeyboardInterrupt:
            logger.info("👋 stopping router...")

        finally:
            try:
                self.consumer.close()
            except:
                pass


def main() -> None:
    """
    Entrypoint: read config path from APP_CONFIG env (default 'config/config.ini')
    and run the Router.
    """
    cfg_path = os.environ.get("APP_CONFIG","config/config.ini")
    RouterApp(cfg_path).run()


if __name__ == "__main__":
    main()