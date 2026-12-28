# Ride-data-platform-late-fare-upserts-and-feature-parity
Two problems inspired by Uber's data platform, built with synthetic data.

Problems and solutions
1. Late-arriving fare updates (lakehouse modernization)

Problem: Trip fares, driver payouts and tax adjustments can arrive hours or days after a ride ends. A traditional data lake can't update single rows, so whole daily partitions get rewritten. That costs compute and leaves analytics stale.

Uber's approach: Uber created Apache Hudi for row-level upserts, incremental pulls and rollback on cloud object storage.

Problem	Solution in this project	Where
Fare corrections arrive late	MERGE INTO Silver by trip_date and trip_id	src/lakehouse.py
Old or replayed updates could overwrite newer fares	Update only when updated_at is newer	src/lakehouse.py
One batch can hold several updates for a trip	Keep the latest row per trip_id before merging	src/lakehouse.py
Rebuilding Gold scans everything	Change Data Feed finds changed driver-days, and only those are recomputed	src/lakehouse.py
Incremental results could drift	Compare Gold with a full rebuild	src/benchmark.py
The benefit needs proof	Time full reload against incremental and count rows aggregated	src/benchmark.py

Payout and tax adjustments are not modelled separately; only fares are. Delta keeps table history for rollback, but no rollback step is included.

2. Training-serving skew (feature store)

Problem: A model needs the same feature value, such as "driver trips in the last 15 minutes", in live inference and in historical training. Separate pipelines can compute it differently.

Problem	Solution in this project	Where
Inference needs fast lookups	Flink writes events to Redis sorted sets	flink/online_job.py
Training needs history	Spark stores the same Kafka events in Delta	src/offline_features.py
Window edges can differ	Both sides use (t-15m, t] (offline applies it in Spark SQL)	src/features.py, src/parity.py
Events can be delivered twice	Deduplicate on trip_id	flink/online_job.py, src/parity.py
Very recent events may not have reached Redis	Serve as of 30 seconds behind the latest event	src/serve.py
Skew can go unnoticed	Log served values, recompute them offline and fail on any mismatch	src/parity.py

The pipeline detects skew; it does not guarantee zero skew.

Architecture
Fares:    JSON batches -> Bronze -> MERGE -> Silver -(Change Data Feed)-> Gold (driver daily earnings)
Features: Kafka -> Flink -> Redis (online) -> serve -> served log --+
          Kafka -> Spark -> Delta (offline) ------------------------+-> parity check

Orchestration: Airflow. Storage: Delta Lake (used instead of Hudi/Iceberg to keep one table format).

Run

Needs Docker with about 8 GB of memory, and internet on the first run.

make up
make password, then open http://localhost:8080 (user admin)
Unpause and trigger fare_upserts, then feature_parity
Read the benchmark and parity_check task logs
Deploy on a server

Use an x86_64 Ubuntu VM with 8 GB RAM or more and about 30 GB of disk.

From your machine: scp ride-lakehouse.zip ubuntu@SERVER_IP:~
On the server: sudo apt-get update && sudo apt-get install -y unzip && unzip ride-lakehouse.zip && cd ride-lakehouse && bash deploy.sh
From your machine: ssh -L 8080:localhost:8080 -L 8081:localhost:8081 ubuntu@SERVER_IP
Open http://localhost:8080 (Airflow) and http://localhost:8081 (Flink)

Keep ports 8080 and 8081 closed to the internet: the Flink UI has no login and can run code. After a server restart, run sudo make up again to resubmit the Flink job. feature_parity runs every 30 minutes once unpaused, so watch disk use.

Results (fill in from your run)
Metric	Full reload	Incremental
Runtime		
Rows aggregated		

Online/offline parity: __ / 50 drivers

Design notes
MERGE only applies newer updated_at values, so replaying a batch is safe for Silver (Bronze is append-only).
Gold recomputes affected driver-days from Silver, so reruns do not double count.
Both stores deduplicate on trip_id and use the window (t-15m, t].
The parity check measures skew. Events that reach Redis late can still cause mismatches.
"Rows aggregated" is not bytes scanned; use the Spark UI for that. At small volumes incremental may not be faster.
On Databricks

src/lakehouse.py holds the logic. Point DATA_DIR at a volume, upload the landing files, and call upsert(spark, "trips") and gold(spark) with the notebook's own spark. This path is not tested.
