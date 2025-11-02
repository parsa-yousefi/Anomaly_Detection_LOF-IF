# -*- coding: utf-8 -*-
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
from logging_setup import setup_logger
from loguru import logger



# ---------------- Common: rate builder ----------------
from configparser import ConfigParser
import numpy as np
import pandas as pd

def build_rates(df: pd.DataFrame, cfg: ConfigParser) -> pd.DataFrame:
    s = cfg["schema"]
    TS_S = s.get("ts_start_col", fallback="window_start")
    TS_E = s.get("ts_end_col",   fallback="window_end")
    DUR  = s.get("duration_col", fallback="duration")
    UP   = s.get("bytes_up_col", fallback="sent_mega_byte")
    DN   = s.get("bytes_dn_col", fallback="rcvd_mega_byte")
    SP   = s.get("sentpkt",      fallback="sentpkt")
    RP   = s.get("rcvdpkt",      fallback="rcvdpkt")


    duration_sec = None
    # if TS_S in df.columns and TS_E in df.columns:
    #     st = pd.to_datetime(df[TS_S], errors="coerce")
    #     en = pd.to_datetime(df[TS_E], errors="coerce")
    #     duration_sec = (en - st).dt.total_seconds()
    if DUR in df.columns:
        dur = pd.to_numeric(df[DUR], errors="coerce")
        duration_sec = dur if duration_sec is None else duration_sec.fillna(dur)

    out = df.copy()
    out["duration"] = duration_sec
    out[UP] = pd.to_numeric(out.get(UP, np.nan), errors="coerce")
    out[DN] = pd.to_numeric(out.get(DN, np.nan), errors="coerce")
    out.loc[out["duration"] <= 0, "duration"] = np.nan

    # kbps = MB * 1024 * 8 / sec
    out["ul_kbps"] = (out[UP]) / out["duration"]
    out["dl_kbps"] = (out[DN]) / out["duration"]

    return out.dropna(subset=["duration", "ul_kbps", "dl_kbps","sentpkt","rcvdpkt"])



# ----------------- Common : Normalize Service Columns ---------------------
def normalize_keys(df: pd.DataFrame, cfg: ConfigParser) -> pd.DataFrame:
    s = cfg["schema"]

    src_col = s.get("src_col", fallback="srcintf").strip()
    dst_col = s.get("dst_col", fallback="dstintf").strip()
    svc_col = s.get("service_col", fallback="service").strip()

    svc_split     = s.getboolean("service_split", fallback=True) 
    svc_split_sep = s.get("service_split_sep", fallback="/")
    svc_split_part= s.getint("service_split_part", fallback=0)   
    out = df.copy()

    for c in [src_col, dst_col, svc_col]:
        if c in out.columns:
            out[c] = out[c].astype(str).str.strip().str.lower()

    out["srcintf"] = out.get(src_col, pd.Series(index=out.index, dtype="object")).fillna("").astype(str)
    out["dstintf"] = out.get(dst_col, pd.Series(index=out.index, dtype="object")).fillna("").astype(str)

    svc_series = out.get(svc_col, pd.Series(index=out.index, dtype="object")).fillna("").astype(str)
    if svc_split and svc_split_sep:
        parts = svc_series.str.split(svc_split_sep, n=1, expand=True)
        svc_base = parts[svc_split_part].fillna("")
    else:
        svc_base = svc_series

    out["service"] = svc_base
    return out


# --------------------------- Combo Algorithm Per 3 Columns ---------------------------- 
def detect_per_combo_simple(df: pd.DataFrame, contamination: float, random_state: int, min_rows: int) -> pd.DataFrame:
    key_cols = ["srcintf", "dstintf", "service"]
    all_rows = []

    for key, grp in df.groupby(key_cols, dropna=False):
        df_combo = grp.copy()

        n = len(df_combo)
        if n < max(5, min_rows):
            df_combo["iso_pred"] = 1
            df_combo["lof_pred"] = 1
            df_combo["final_consensus"] = False
            all_rows.append(df_combo)
            continue

        X = df_combo[["duration", "ul_kbps", "dl_kbps","sentpkt","rcvdpkt"]].astype(float).values

        # IsolationForest
        iso = IsolationForest(contamination=contamination, random_state=random_state)
        iso_pred = iso.fit_predict(X)

        # LOF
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
def _encode_onehot(df, col, max_uniques=None):
    s = df[col].fillna("__NA__").astype(str)
    if max_uniques is not None and s.nunique(dropna=False) > max_uniques:
        top = s.value_counts().index[:max_uniques]
        s = s.where(s.isin(top), "__OTHER__")
    D = pd.get_dummies(s, prefix=col, drop_first=False)
    return D.values

def _encode_hash(df, col, n_features=64):
    rows = [{f"{col}={str(v)}": 1} for v in df[col].fillna("__NA__").astype(str)]
    hasher = FeatureHasher(n_features=n_features, input_type="dict", alternate_sign=False)
    return hasher.transform(rows).toarray()


def build_feature_matrix(df_feat: pd.DataFrame, cfg: ConfigParser) -> np.ndarray:
    base_num = ["duration", "ul_kbps", "dl_kbps","sentpkt","rcvdpkt"]
    extra_num = [c.strip() for c in cfg["schema"].get("numeric_extra", fallback="").split(",") if c.strip()]
    use_num = base_num + extra_num
    for c in use_num:
        df_feat[c] = pd.to_numeric(df_feat.get(c), errors="coerce")
    X_num = df_feat[use_num].astype(float).fillna(0.0).values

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
        blocks.append(Xc)
    return np.hstack(blocks) if len(blocks) > 1 else X_num



# ---------------- Detectors (Strategy classes) ----------------
class BaseDetector:
    def detect(self, df_raw: pd.DataFrame) -> pd.DataFrame:
        raise NotImplementedError


class DetectorVectorIFLOF(BaseDetector):
    def __init__(self, cfg: ConfigParser):
        self.cfg = cfg

    def detect(self, df_raw: pd.DataFrame) -> pd.DataFrame:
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

        df0 = normalize_keys(df_raw, self.cfg) 
        df1 = build_rates(df0, self.cfg)
        if len(df1) < MINN:
            return pd.DataFrame()
        X = build_feature_matrix(df1, self.cfg)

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

        out = df1.copy()
        out["iso_pred"] = iso_pred
        out["lof_pred"] = lof_pred
        out["final_consensus"] = (out["iso_pred"]==-1) & (out["lof_pred"]==-1)
        return out

# ---------------- Router orchestrator ----------------
class RouterApp:
    def __init__(self, cfg_path="config/config.ini"):
        self.cfg = ConfigParser()
        self.cfg.read(cfg_path)
        self.detector = DetectorVectorIFLOF(self.cfg)


        dbg = self.cfg["debug"] if "debug" in self.cfg else {}
        setup_logger(
            app_name="router",
            level=(dbg.get("log_level", "INFO") if dbg else "INFO"),
            logs_dir=(dbg.get("log_dir", "/app/logs") if dbg else "/app/logs"),
            json_mode=(dbg.getboolean("log_json", fallback=False) if dbg else False),
        )
        logger.info("Router starting with cfg {}", cfg_path)

        
        k = self.cfg["kafka"]
        self.BOOT = k.get("bootstrap", "redpanda:9092")
        self.RAW  = k.get("in_topic",  "raw_data")
        self.OUTN = k.get("out_normal","normal")
        self.OUTA = k.get("out_anom",  "anomaly")

        r = self.cfg["router"]
        self.MODE  = r.get("mode", "per_combo_duration").strip().lower()
        self.BATCH = r.getint("batch", 50)
        self.IDLE  = r.getfloat("idle_flush_sec", 2.0)
        self.CONT  = r.getfloat("contamination", 0.01)
        self.RAND  = r.getint("random_state", 42)
        self.MINR  = r.getint("min_rows_per_combo", 5)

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
        if self.MODE == "per_combo_duration":
            df0 = normalize_keys(df_raw, self.cfg)
            df1 = build_rates(df0, self.cfg)
            # print(f"df is {df1}")
            if df1.empty:
                return df1
            return detect_per_combo_simple(df1, contamination=self.CONT, random_state=self.RAND, min_rows=self.MINR)

        elif self.MODE == "vector":
            return self.detector.detect(df_raw)

        else:
            logger.warning(f"⚠️ unknown mode={self.MODE}; fallback to per_combo_duration")
            df0 = normalize_keys(df_raw, self.cfg)
            df1 = build_rates(df0, self.cfg)
            if df1.empty: return df1
            return detect_per_combo_simple(df1, contamination=self.CONT, random_state=self.RAND, min_rows=self.MINR)

    def run(self):
        logger.info(f"🚀 Router(mode={self.MODE}) in={self.RAW} out=({self.OUTN},{self.OUTA}) bootstrap={self.BOOT}")
        buffer, last_flush = [], time.monotonic()

        try:
            while True:
                msgs = self.consumer.consume(num_messages=200, timeout=1.0)
                now = time.monotonic()

                if msgs:
                    for msg in msgs:
                        if msg is None or msg.error():
                            continue
                        val = msg.value()
                        if not val:
                            continue
                        try:
                            payload = json.loads(val.decode("utf-8"))
                        except Exception:
                            continue
                        buffer.append(payload)

                if (len(buffer) >= self.BATCH) and len(buffer) > 0:
                    df_raw = pd.DataFrame(buffer); buffer.clear(); last_flush = now
                    res = self._process_batch(df_raw)
                    if res is None or res.empty:
                        continue
                    for rec in res.to_dict(orient="records"):
                        out_t = self.out_anom if rec.get("final_consensus") else self.out_norm
                        self.producer.produce(out_t.name, json.dumps(rec, default=str).encode("utf-8"))
                    self.producer.flush()

                    good = int((~res["final_consensus"]).sum())
                    bad  = int(res["final_consensus"].sum())
                    print(f"✅ batch published: anomaly={bad} normal={good} rows={len(res)}")

        except KeyboardInterrupt:
            logger.info("👋 stopping router...")
        finally:
            try: self.consumer.close()
            except: pass


def main():
    cfg_path = os.environ.get("APP_CONFIG","config/config.ini")
    RouterApp(cfg_path).run()

if __name__ == "__main__":
    main()
