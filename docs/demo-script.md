# Demo script (about 8 minutes)

The live part of the final presentation, in the order of the "Live System
Demonstration" slide. Each step says what to click, what to say and what the
audience should see. Operator details (start, stop, failures) are in
[demo-guide.md](demo-guide.md).

## 15 minutes before

| Check | Command or page | Expected |
|---|---|---|
| Cluster and pods | `make gke-status` | every pod `Running`, `hospital-stream` RUNNING |
| Stream starts from a quiet state | **Streaming** | generator paused, Kafka backlog near 0 |
| Warm the slow pages | open **Batch import** and **SQL** once (Trino example) | storage table and query results appear |
| Terminal ready | `kubectl get pods -n hospital-lake -o wide` | pods spread over the four VMs |

## The script

| Time | Page and action | What to say | What the audience sees |
|---|---|---|---|
| 0:00 | Terminal: `kubectl get pods -n hospital-lake -o wide` | "Everything runs on GKE: three Kafka brokers, four MinIO pods, Spark driver and executors on different VMs." | pods on four nodes |
| 0:40 | **Streaming** → **Start stream** | "This is the speed layer. Events go to Kafka, Spark Structured Streaming reads them every few seconds." | *Events sent* grows; Prometheus cards show rows per second and Kafka backlog |
| 1:30 | **Manual entry** → **Fill example** → **1. Admit** | "One admission is one Kafka event. It will appear in one to three minutes, so we continue meanwhile." | the event is accepted |
| 2:00 | **Batch import** → **Import example batch** | "This is the batch layer. Fifteen synthetic patients with deliberate errors go into Bronze. Silver rejects bad rows and keeps the reason." | Bronze rows written; checks show one duplicate encounter and one non canonical department |
| 3:00 | Same page, storage table | "Iceberg tables on MinIO hold the history, ClickHouse the live aggregates, MongoDB one document per event." | file counts and sizes per layer; MongoDB document count |
| 3:40 | **Dashboard** | "Top: the speed layer from ClickHouse. Bottom: Gold history through Trino. Two layers, served side by side." | census and recent admissions; Gold tables |
| 4:30 | **SQL**, Trino, *Admissions per department (Gold)* → **Run** | "Historical SQL on the lakehouse." | rows from Gold |
| 5:00 | **SQL**, MongoDB, *Events per type* → **Run** | "Our NoSQL store: the same events as documents, queried with an aggregation pipeline." | counts per event type |
| 5:30 | **Manual entry** → **2. Transfer to ICU** → **3. Discharge** | "Back to our patient: the journey is read from MongoDB with one index lookup." | admission now visible in the journey; next steps follow |
| 6:30 | **Patients**, search the `P-MAN-DEMO-...` ID | "The same visit, found by patient." | the visit with its journey |
| 7:15 | **Streaming** → **Flush** | "Flush discharges what we opened, through Kafka like any other event. Nothing is deleted." | census returns toward its previous value |

## If something is slow

- The journey step has not appeared yet: say it is waiting for the next
  micro-batch commit, show **Streaming** (rows per second), and come back.
- **Batch import** storage table loading: it reads Iceberg metadata for every
  table (about 30 s the first time); continue with **Dashboard**.
- The website shows "data source not ready": open the same query on **SQL**, or
  show the slide with the measured results instead.
