# CEM Streaming Anomaly Detection (Redpanda + Quix Streams)

An end-to-end **streaming anomaly/fluctuation detection** pipeline built on **Redpanda (Kafka API)** and **Quix Streams** using a **dual-model vote (IsolationForest + LOF)**.  
The **router** consumes records from `raw_data`, performs lightweight feature engineering, batches by **count**, runs detection, and routes each record to **`normal`** or **`anomaly`** topics.

> **Note:** This version is **router-only** (no database sink). You can add a sink/DB later if needed.

---

## ✨ Features

- **Producer (optional)**: stream CSV rows (e.g., `data/ipdr.csv`) into `raw_data`.
- **Router / Detector**:
  - Feature engineering:
    - Use `duration` column as seconds (no start/end needed).
    - Compute throughput features with **your convention** (kept from code):
      - `ul_kbps = sent_mega_byte / duration`
      - `dl_kbps = rcvd_mega_byte / duration`
      - (Name “kbps” is preserved for compatibility even though units are derived as “value/duration”.)
    - Require `sentpkt` and `rcvdpkt` to be numeric.
  - Models:
    - **IsolationForest** (always)
    - **LocalOutlierFactor** (auto-enabled when the batch is large enough; safe neighbor count chosen)
  - **Two operation modes**:
    1) `per_combo_duration`: detect per `(srcintf, dstintf, service)` group.
    2) `vector`: numeric + categorical features (one-hot / hashing) in one matrix, then IF+LOF.
  - **Consensus labeling**: mark a record as anomaly **only if both IF and LOF** vote outlier.
  - Publishes enriched messages to **`normal`** or **`anomaly`**.

---

## 🗂️ Project Structure

```
CEM/
├─ src/
│  ├─ flactuation_detect.py    # router: features + IF/LOF + routing
│  ├─ logging_setup.py         # Loguru configuration helper
│  ├─ requirements.txt
│  └─ config/
│     └─ config.ini
└─ srv/
    └─ docker-compose.yml       # Router service
```

---

---

## 🧰 Requirements

- Docker & Docker Compose (recommended)
- Python 3.10+ (for local runs)
- Python packages (when running locally):
  ```bash
  pip install quixstreams pandas numpy scikit-learn loguru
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

  router:
    build:
      context: ..
      dockerfile: src/Dockerfile
    image: cem-router:1.0.0
    container_name: cem-router
    environment:
      - APP_CONFIG=/app/config/config.ini
      - PYTHONUNBUFFERED=1
    command: ["python", "/app/src/flactuation_detect.py"]
    depends_on:
      redpanda:
        condition: service_healthy
    volumes:
      - ../src/config/config.ini:/app/config/config.ini:ro
      - ../src/flactuation_detect.py:/app/src/flactuation_detect.py:rw
      - ../src/logging_setup.py:/app/src/logging_setup.py:rw
      - ../src/requirements.txt:/app/requirements.txt:ro
      - ../logs:/app/logs
    restart: unless-stopped
```

Start services:
```bash
cd srv
docker compose up -d
curl http://localhost:9644/v1/status/ready   # should return "true"
```

---

## ⚙️ Configuration (src/config/config.ini)

[kafka]
bootstrap = redpanda:9092
in_topic = raw_data
out_normal = normal
out_anom = anomaly

[router]
mode = per_combo_duration       ; or: vector
consumer_group = router-group
batch = 30
idle_flush_sec = 2.0            ; kept for compatibility
contamination = 0.05            ; smaller → stricter (fewer anomalies)
random_state = 42
min_rows_per_combo = 5          ; per-combo mode guard

[schema]
duration_col = duration
bytes_up_col = sent_mega_byte
bytes_dn_col = rcvd_mega_byte
sentpkt = sentpkt
rcvdpkt = rcvdpkt
src_col = srcintf
dst_col = dstintf
service_col = service
service_split = true
service_split_sep = /
service_split_part = 0          ; take the part before "/" to reduce cardinality
numeric_extra =
categorical_spec = srcintf:onehot:60, dstintf:onehot:80, service:hash:256

[debug]
log_level = INFO
log_json = false
log_dir = /app/logs

Key points
	•	bootstrap:
	•	Use redpanda:9092 from containers on the same compose network.
	•	Use localhost:19092 from host tools (CLI, local Python).
	•	mode:
	•	per_combo_duration: runs IF+LOF inside each (srcintf,dstintf,service) group using numeric features.
	•	vector: adds configurable categorical encodings (one-hot or hashing) to numeric features, then IF+LOF.
	•	contamination:
	•	Expected anomaly fraction. Lower values (e.g., 0.005) make the detector stricter.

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

```bash
cd srv
docker-compose up -d --build
```

---

## 🧠 Detection Logic

	•	Feature engineering
	•	Use duration directly (seconds). Invalid/≤0 durations are dropped.
	•	Compute throughputs (kept as in your code convention):
	•	ul_kbps = sent_mega_byte / duration
	•	dl_kbps = rcvd_mega_byte / duration
	•	Keep rows only if sentpkt & rcvdpkt are present/numeric.
	•	Models
	•	IsolationForest always runs.
	•	LOF runs when feasible (batch size ≥ guard, neighbors < n).
Neighbor count is auto-selected safely.
	•	Labeling & routing
	•	Anomaly iff both IF and LOF vote outlier → publish to anomaly.
	•	Otherwise publish to normal.


---

## 🧪 Making the Detector Stricter

	•	Decrease contamination (e.g., from 0.05 → 0.01 or 0.005).
	•	Ensure batches are not too small (raise batch if needed).
	•	In vector mode:
	•	Prefer hashing for high-cardinality columns (e.g., service:hash:256) instead of wide one-hot.
	•	Limit one-hot with caps (e.g., srcintf:onehot:60).


---

## 🔍 Observability & Troubleshooting

	•	Check topics/groups with rpk inside Redpanda:

  ```bash
docker exec -it <redpanda-container> rpk topic list --brokers=redpanda:9092
docker exec -it <redpanda-container> rpk topic consume raw_data -n 3 --brokers=redpanda:9092
docker exec -it <redpanda-container> rpk group list --brokers=redpanda:9092
  ```
- Common issues:
  •	**Topic not found / controller timeout**: ensure Redpanda is healthy; use correct bootstrap.
	•	**_TRANSPORT / brokers down: wrong bootstrap or DNS** : from containers use redpanda:9092.
	•	**No output: router flushes when buffer >= batch** : raise input rate or lower batch.
	•	**Rows dropped: verify duration > 0, sentpkt, rcvdpkt numeric** : fix [schema] names.

---

## 🙌 Acknowledgements

- [Redpanda](https://redpanda.com/) – Kafka‑API compatible streaming platform  
- [Quix Streams](https://github.com/quixio/quix-streams) – Python streaming client  
- [scikit‑learn](https://scikit-learn.org/) – ML algorithms (IF, LOF)
=======
- [Redpanda](https://redpanda.com/) — Kafka-API compatible streaming platform  
- [Quix Streams](https://github.com/quixio/quix-streams) — Python streaming client  
- [scikit-learn](https://scikit-learn.org/) — IF & LOF models
