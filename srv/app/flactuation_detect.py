# -*- coding: utf-8 -*-
import json, time
from collections import deque
from configparser import ConfigParser
from pathlib import Path

import numpy as np
import pandas as pd
from quixstreams import Application
from sklearn.ensemble import IsolationForest
from sklearn.neighbors import LocalOutlierFactor


# ---------- config ----------
def load_config(path: str | None = None) -> ConfigParser:
    cfg = ConfigParser()
    candidates = [Path(path)] if path else [
        Path("src/config/config.ini"),
        Path("/app/src/config/config.ini"),
    ]
    cfg.read([str(p) for p in candidates if p and p.exists()])

    # defaults (if file missing or key absent)
    if "kafka" not in cfg:
        cfg["kafka"] = {}
    k = cfg["kafka"]
    k.setdefault("bootstrap", "host.docker.internal:19092")
    k.setdefault("in_topic", "raw_data")
    k.setdefault("out_topic_normal", "normal")
    k.setdefault("out_topic_anomaly", "anomaly")
    k.setdefault("group_router", "router-group")
    k.setdefault("auto_offset_reset", "earliest")

    if "router" not in cfg:
        cfg["router"] = {}
    r = cfg["router"]
    r.setdefault("use_db", "false")
    r.setdefault("batch_size", "30")
    r.setdefault("time_trigger_s", "5")
    r.setdefault("min_for_model", "3")
    r.setdefault("contamination", "0.05")
    r.setdefault("random_state", "42")

    if "schema" not in cfg:
        cfg["schema"] = {}
    s = cfg["schema"]
    s.setdefault("ts_start_col", "window_start")
    s.setdefault("ts_end_col", "window_end")
    s.setdefault("duration_col", "duration")
    s.setdefault("bytes_up_col", "sent_mega_byte")
    s.setdefault("bytes_dn_col", "rcvd_mega_byte")
    s.setdefault("apn_col", "gw")           # apn = gw
    s.setdefault("sessionid_col", "sessionid")
    return cfg


# ---------- feature engineering ----------
def build_rates(df: pd.DataFrame, cfg: ConfigParser) -> pd.DataFrame:
    s = cfg["schema"]
    TS_S = s.get("ts_start_col", fallback="window_start")
    TS_E = s.get("ts_end_col",   fallback="window_end")
    DUR  = s.get("duration_col", fallback="duration")
    UP   = s.get("bytes_up_col", fallback="sent_mega_byte")
    DN   = s.get("bytes_dn_col", fallback="rcvd_mega_byte")

    duration_sec = None
    if TS_S in df.columns and TS_E in df.columns:
        st = pd.to_datetime(df[TS_S], errors="coerce")
        en = pd.to_datetime(df[TS_E], errors="coerce")
        duration_sec = (en - st).dt.total_seconds()

    if DUR in df.columns:
        dur = pd.to_numeric(df[DUR], errors="coerce")
        duration_sec = dur if duration_sec is None else duration_sec.fillna(dur)

    out = df.copy()
    out["duration_sec"] = duration_sec
    out[UP] = pd.to_numeric(out.get(UP, np.nan), errors="coerce")
    out[DN] = pd.to_numeric(out.get(DN, np.nan), errors="coerce")
    out.loc[out["duration_sec"] <= 0, "duration_sec"] = np.nan

    # kbps = MB * 1024 * 8 / sec
    out["ul_kbps"] = (out[UP] * 1024.0 * 8.0) / out["duration_sec"]
    out["dl_kbps"] = (out[DN] * 1024.0 * 8.0) / out["duration_sec"]

    return out.dropna(subset=["duration_sec", "ul_kbps", "dl_kbps"])


# ---------- detection ----------
def detect_batch(df: pd.DataFrame, cfg: ConfigParser) -> pd.DataFrame:
    X = df[["duration_sec", "ul_kbps", "dl_kbps"]].astype(float).values
    n = len(df)
    r = cfg["router"]
    contam = r.getfloat("contamination", fallback=0.05)
    rs     = r.getint("random_state",   fallback=42)
    min_n  = r.getint("min_for_model",  fallback=3)

    # IsolationForest
    iso = IsolationForest(contamination=contam, random_state=rs)
    iso_pred = iso.fit_predict(X)

    # LOF only if safe
    lof_pred = np.ones(n, dtype=int)
    if n >= min_n:
        nn = min(20, max(5, int(0.1 * n)))
        nn = min(nn, n - 1)
        if nn >= 2:
            try:
                lof = LocalOutlierFactor(n_neighbors=nn, contamination=contam)
                lof_pred = lof.fit_predict(X)
            except Exception:
                pass  # fallback

    out = df.copy()
    out["iso_pred"] = iso_pred
    out["lof_pred"] = lof_pred
    out["both_anomaly"] = (out["iso_pred"] == -1) & (out["lof_pred"] == -1)
    return out


# ---------- routing ----------
def flush_and_route(buffer, producer, out_norm, out_anom, cfg):
    if not buffer:
        return
    df_raw = pd.DataFrame(list(buffer))
    buffer.clear()

    df_feat = build_rates(df_raw, cfg)
    if len(df_feat) < cfg["router"].getint("min_for_model", fallback=3):
        return

    out_df = detect_batch(df_feat, cfg)

    for rec in out_df.to_dict(orient="records"):
        topic = out_anom if rec.get("both_anomaly") else out_norm
        producer.produce(topic, json.dumps(rec).encode("utf-8"))

    producer.flush()
    print(f"✅ batch → anomaly={int(out_df['both_anomaly'].sum())} | normal={int((~out_df['both_anomaly']).sum())}")


def main():
    cfg  = load_config()
    k = cfg["kafka"]

    app = Application(
        broker_address=k.get("bootstrap"),
        consumer_group=k.get("group_router"),
        auto_offset_reset=k.get("auto_offset_reset"),
    )

    in_topic  = k.get("in_topic")
    out_norm  = k.get("out_topic_normal")
    out_anom  = k.get("out_topic_anomaly")

    consumer = app.get_consumer()
    consumer.subscribe([in_topic])
    producer = app.get_producer()

    buffer = deque()
    last_flush = time.time()
    batch_size = cfg["router"].getint("batch_size", fallback=30)
    time_trigger_s = cfg["router"].getfloat("time_trigger_s", fallback=5.0)

    print(f"🚀 Router in={in_topic} out=({out_norm},{out_anom}) bootstrap={k.get('bootstrap')}")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                # time-based flush
                if buffer and (time.time() - last_flush >= time_trigger_s):
                    flush_and_route(buffer, producer, out_norm, out_anom, cfg)
                    last_flush = time.time()
                continue

            val = msg.value()
            if not val:
                continue

            try:
                payload = json.loads(val.decode("utf-8"))
            except Exception:
                continue

            buffer.append(payload)

            # count-based flush
            if len(buffer) >= batch_size:
                flush_and_route(buffer, producer, out_norm, out_anom, cfg)
                last_flush = time.time()

    except KeyboardInterrupt:
        pass
    finally:
        if buffer:
            flush_and_route(buffer, producer, out_norm, out_anom, cfg)


if __name__ == "__main__":
    main()
