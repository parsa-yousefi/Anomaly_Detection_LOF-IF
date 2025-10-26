<<<<<<< HEAD
<<<<<<< HEAD
# AD
Unsupervised Streaming Anomaly Detection
=======
# CEM Streaming Anomaly Detection (Redpanda + Quix Streams)
=======
# CEM Streaming Anomaly Detection (Redpanda + Quix Streams + PostgreSQL)
>>>>>>> 1ca08d0 (add PostgreSQL sink for pipeline metrics and predictions)

An end-to-end streaming pipeline to detect **fluctuations/anomalies** in network session metrics using **Redpanda (Kafka API)** and **Quix Streams** with **IsolationForest + LOF**.  
The router reads records from `raw_data`, builds throughput features (UL/DL kbps), batches by **count** and **time**, runs anomaly detection, and routes each record to `normal` or `anomaly`.  
Batch-level metrics and per-record predictions (key fields only) are stored in **PostgreSQL**.

---

## ✨ Features

- **Producer**: streams rows from `data/ipdr.csv` to topic `raw_data`.
- **Router / Detector**:
  - Feature engineering:
    - `duration_sec` from `window_start/window_end` or `duration`
    - `ul_kbps = sent_mega_byte * 1024 * 8 / duration_sec`
    - `dl_kbps = rcvd_mega_byte * 1024 * 8 / duration_sec`
  - Models:
    - **IsolationForest** (always)
    - **LocalOutlierFactor (LOF)** when `n ≥ 3` and `n_neighbors < n` (auto-chosen in `[5..20]`)
  - **Dual triggers**: batch by count (`BATCH_SIZE`) or by time (`TIME_TRIGGER_S`)
  - Publishes enriched messages (with `msg_id`, `is_anomaly_pred`, key fields) to `normal` or `anomaly`
  - Stores **batch-level metrics** in DB
- **Consumer (DB Sink)**: writes per-record predictions (key fields only, no raw JSON) to DB
- **DB**: PostgreSQL + Adminer for browsing

---

## 🗂️ Project Structure

```
CEM/
├─ data/
│  └─ ipdr.csv
├─ src/
│  ├─ db.py                       # PG connection, DDL, batch-metrics insert
│  ├─ producer.py                 # CSV → raw_data
│  ├─ flactuation_detect.py       # Router: features + IF/LOF + route + batch metrics
│  └─ consumer.py                 # DB sink: insert records into predictions
└─ srv/
   └─ docker-compose.yml             # Redpanda + PostgreSQL + Adminer
```

---

## 🧰 Prerequisites

- Docker & Docker Compose
- Python 3.10+
- Python packages:
  ```bash
  pip install quixstreams pandas numpy scikit-learn psycopg2-binary
  ```

---

## 🐳 Docker Compose (Redpanda + PostgreSQL + Adminer)

Example `srv/docker-compose.yml`:

```yaml
version: '3.9'
services:
  redpanda:
    image: redpandadata/redpanda:v24.2.5
    command:
      - redpanda
      - start
      - --overprovisioned
      - --smp=1
      - --memory=1G
      - --reserve-memory=0M
      - --node-id=0
      - --kafka-addr=PLAINTEXT://0.0.0.0:9092,OUTSIDE://0.0.0.0:19092
      - --advertise-kafka-addr=PLAINTEXT://redpanda:9092,OUTSIDE://localhost:19092
      - --check=false
    ports:
      - "19092:19092"   # outside listener for host apps
      - "9644:9644"     # admin API
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:9644/v1/status/ready"]
      interval: 3s
      timeout: 2s
      retries: 30

  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: cem
      POSTGRES_PASSWORD: cem
      POSTGRES_DB: cemdb
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U cem -d cemdb"]
      interval: 5s
      timeout: 3s
      retries: 30

  adminer:
    image: adminer:latest
    ports:
      - "9090:8080"
    depends_on:
      postgres:
        condition: service_healthy

volumes:
  pgdata:
```

Start services:
```bash
cd srv
docker compose up -d
curl http://localhost:9644/v1/status/ready   # should return "true"
```

---

## 📦 Python Setup

```bash
python -m venv .venv
# Windows
. .venv/Scripts/activate
# Linux/Mac
# source .venv/bin/activate

pip install --upgrade pip
pip install quixstreams pandas numpy scikit-learn psycopg2-binary
```

---

## ▶️ Run the Services

Open **three terminals** (venv activated):

1) **Producer** → `raw_data`
```bash
python src/producer.py
```

2) **Router / Detector** → `normal` & `anomaly` + batch metrics
```bash
python src/flactuation_detect.py
```

3) **Consumer (DB Sink)** → writes to `predictions`
```bash
python src/consumer.py
```

DB browser: **Adminer** at `http://localhost:9090`  
Credentials: DB `cemdb`, user `cem`, password `cem`

---

## 🗄️ Database Schema

```sql
CREATE TABLE IF NOT EXISTS pipeline_metrics (
  id BIGSERIAL PRIMARY KEY,
  ts TIMESTAMP NOT NULL DEFAULT NOW(),
  batch_size INT NOT NULL,
  processed INT NOT NULL,
  anomalies INT NOT NULL,
  mode TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS predictions (
  msg_id UUID PRIMARY KEY,
  ts TIMESTAMP NOT NULL DEFAULT NOW(),
  topic TEXT NOT NULL,                 -- "normal" | "anomaly"
  is_anomaly_pred BOOLEAN NOT NULL,

  apn TEXT NULL,
  sessionid TEXT NULL,
  duration_sec DOUBLE PRECISION NULL,
  ul_kbps DOUBLE PRECISION NULL,
  dl_kbps DOUBLE PRECISION NULL,
  anomaly_mode TEXT NULL,
  window_start TIMESTAMP NULL,
  window_end   TIMESTAMP NULL
);

CREATE TABLE IF NOT EXISTS labels (
  msg_id UUID PRIMARY KEY,
  ts TIMESTAMP NOT NULL DEFAULT NOW(),
  is_anomaly_label BOOLEAN NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_predictions_topic_ts ON predictions(topic, ts);
CREATE INDEX IF NOT EXISTS idx_predictions_apn_ts   ON predictions(apn, ts);
```

- `pipeline_metrics`: batch summary (processed, anomalies, model mode)  
- `predictions`: per-record output (with `msg_id` and key fields)  
- `labels`: ground-truth for accuracy

---

## 🧠 Detection Logic

- **Feature engineering**
  - `duration_sec` from `window_start` & `window_end` or `duration`
  - `ul_kbps = sent_mega_byte * 1024 * 8 / duration_sec`
  - `dl_kbps = rcvd_mega_byte * 1024 * 8 / duration_sec`
  - Drop invalid rows (NaN / non-positive duration/rates)

- **Models**
  - IsolationForest: always on
  - LOF: only when `n ≥ 3` and `n_neighbors < n` (auto in `[5..20]`)
  - Decision: **anomaly** iff **both** models say outlier; else **normal**
  - Small batches / LOF errors: fall back to **IF-only**

- **Batching**
  - **Count trigger** (`BATCH_SIZE`)
  - **Time trigger** (`TIME_TRIGGER_S` with at least `MIN_FOR_MODEL` rows)
  - **Final flush** on shutdown

---

## 🎯 Accuracy

To compute accuracy, populate the `labels` table with ground-truth for some `msg_id`s, then:

```sql
SELECT
  SUM(CASE WHEN p.is_anomaly_pred = l.is_anomaly_label THEN 1 ELSE 0 END)::float /
  NULLIF(COUNT(*), 0) AS accuracy
FROM predictions p
JOIN labels l ON l.msg_id = p.msg_id;
```

---

## 🔍 Observability & Troubleshooting

- Optional UI: Kafka UI / Redpanda Console
- `rpk` inside Redpanda container:
  ```bash
  docker exec -it <redpanda> rpk topic list --brokers=localhost:9092
  docker exec -it <redpanda> rpk topic consume raw_data -n 5 --brokers=localhost:9092
  docker exec -it <redpanda> rpk group list --brokers=localhost:9092
  ```
- Common issues:
  - **Topic not found / Timed out**: ensure Redpanda is healthy (two listeners + advertised outside `localhost:19092`)
  - **_TRANSPORT**: broker address not reachable; use `localhost:19092` everywhere
  - **No members**: `poll()` loop not running / consumer stopped
  - **LOF n_neighbors error**: guards in router handle this; keep them if you modify code

---

## 🧭 Architecture Flow

```
producer (raw_data CSV)  --->  router (features + IF/LOF)
                                   ├──> topic: normal
                                   └──> topic: anomaly
                                         |
                                         v
                              consumer (DB sink → predictions)
                                   |
                                   └──> labels (optional)
                                           |
                                           └── accuracy (JOIN)
```

---

## ⚙️ Important Configs

- **Broker**: `localhost:19092` (outside listener)
- **Topics**: input `raw_data`, outputs `normal`, `anomaly`
- **Batching**: `BATCH_SIZE=30`, `TIME_TRIGGER_S=5`, `MIN_FOR_MODEL=3`
- **Models**: `CONTAM=0.05`; LOF neighbors auto in `[5..20]`

---

## 🙌 Acknowledgements

<<<<<<< HEAD
- [Redpanda](https://redpanda.com/) – Kafka‑API compatible streaming platform  
- [Quix Streams](https://github.com/quixio/quix-streams) – Python streaming client  
- [scikit‑learn](https://scikit-learn.org/) – ML algorithms (IF, LOF)
>>>>>>> 03c4f1f (Add ReadMe File)
=======
- [Redpanda](https://redpanda.com/) — Kafka-API compatible streaming platform  
- [Quix Streams](https://github.com/quixio/quix-streams) — Python streaming client  
- [scikit-learn](https://scikit-learn.org/) — IF & LOF models
>>>>>>> 1ca08d0 (add PostgreSQL sink for pipeline metrics and predictions)
