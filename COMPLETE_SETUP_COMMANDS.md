# Complete Setup Commands - Kafka Streaming Data Lakehouse

## 1. Create Project Structure

```bash
# Create main project directory
mkdir -p kafka-lakehouse
cd kafka-lakehouse

# Create subdirectories
mkdir -p producer
mkdir -p spark-apps
mkdir -p trino/catalog
```

**Directory structure:**
```
kafka-lakehouse/
├── producer/
├── spark-apps/
└── trino/
    └── catalog/
```

---

## 2. Create Configuration Files

Create the following files with the content provided in the documentation:

1. `docker-compose.yml` (in kafka-lakehouse/)
2. `producer/producer.py`
3. `producer/Dockerfile`
4. `producer/requirements.txt`
5. `spark-apps/kafka_to_iceberg.py`
6. `trino/catalog/nessie.properties`

---

## 3. Start Docker Services

```bash
# Start all services
docker compose up -d

# Wait for services to initialize
sleep 20

# Check all containers are running
docker ps
```

**Expected output:** 8 containers running (minio, postgres, nessie, kafka, kafka-ui, spark-iceberg, trino, api-producer)

---

## 4. Setup MinIO

```bash
# Create MinIO alias
docker exec minio mc alias set myminio http://localhost:9000 admin password

# Create warehouse bucket
docker exec minio mc mb myminio/warehouse

# Verify bucket exists
docker exec minio mc ls myminio
```

**Expected output:** `warehouse/` should be listed

---

## 5. Create Kafka Topic

```bash
# Create topic with 3 partitions
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic api_events \
  --partitions 3 \
  --replication-factor 1

# Verify topic creation
docker exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# Describe topic details
docker exec kafka /opt/kafka/bin/kafka-topics.sh --describe \
  --bootstrap-server localhost:9092 \
  --topic api_events
```

**Expected output:** Topic `api_events` with 3 partitions

---

## 6. Apply Spark Configuration Workaround

```bash
# Fix spark-defaults.conf (required for tabulario/spark-iceberg image)
docker exec spark-iceberg bash -c 'cat > /opt/spark/conf/spark-defaults.conf << EOF
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.projectnessie.spark.extensions.NessieSparkSessionExtensions
spark.sql.catalog.nessie=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.nessie.catalog-impl=org.apache.iceberg.nessie.NessieCatalog
spark.sql.catalog.nessie.uri=http://nessie:19120/api/v1
spark.sql.catalog.nessie.ref=main
spark.sql.catalog.nessie.warehouse=s3://warehouse/
spark.sql.catalog.nessie.io-impl=org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.nessie.s3.endpoint=http://minio:9000
spark.sql.catalog.nessie.s3.path-style-access=true
spark.sql.catalog.nessie.s3.access-key-id=admin
spark.sql.catalog.nessie.s3.secret-access-key=password
EOF'
```

**Note:** This must be reapplied after container restart!

---

## 7. Verify Services are Running

```bash
# Check Nessie API
curl http://localhost:19120/api/v1/config

# Check Kafka is responding
docker exec kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# Check MinIO health
docker exec minio curl -f http://localhost:9000/minio/health/live

# Check PostgreSQL
docker exec postgres pg_isready -U nessie_user

# Check Producer logs
docker logs api-producer --tail 20
```

**Expected:** All services respond without errors, producer shows "✅ Sent X records to Kafka"

---

## 8. Verify Data in Kafka

```bash
# View messages in Kafka topic
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic api_events \
  --from-beginning \
  --max-messages 5
```

**Expected:** 5 JSON messages displayed

---

## 9. Start Spark Streaming Job

```bash
# Start streaming job (keep this terminal open)
docker exec -it spark-iceberg spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,software.amazon.awssdk:bundle:2.20.18,software.amazon.awssdk:url-connection-client:2.20.18 \
  /opt/spark-apps/kafka_to_iceberg.py
```

**Expected output:**
```
✅ Spark session created
✅ Connected to Kafka topic 'api_events'
✅ Data schema: (shows schema)
✅ Database 'nessie.streaming' ready
✅ Streaming query is now ACTIVE
```

**Keep this terminal open!** The streaming job runs continuously.

---

## 10. Verify Data in MinIO

```bash
# List files in MinIO warehouse
docker exec minio mc ls --recursive myminio/warehouse/streaming.db/api_events/
```

**Expected:** Files appearing in:
- `streaming.db/api_events/metadata/` (JSON and AVRO files)
- `streaming.db/api_events/data/event_date=YYYY-MM-DD/` (Parquet files)

**Or via Web Console:**
- Open http://localhost:9001
- Login: admin/password
- Browse: warehouse → streaming.db → api_events

---

## 11. Query Data with Spark SQL (Interactive)

```bash
# Open interactive Spark SQL session
docker exec -it spark-iceberg spark-sql \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,software.amazon.awssdk:bundle:2.20.18,software.amazon.awssdk:url-connection-client:2.20.18 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.projectnessie.spark.extensions.NessieSparkSessionExtensions \
  --conf spark.sql.catalog.nessie=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.nessie.catalog-impl=org.apache.iceberg.nessie.NessieCatalog \
  --conf spark.sql.catalog.nessie.uri=http://nessie:19120/api/v1 \
  --conf spark.sql.catalog.nessie.ref=main \
  --conf spark.sql.catalog.nessie.warehouse=s3://warehouse/ \
  --conf spark.sql.catalog.nessie.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.nessie.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.nessie.s3.path-style-access=true \
  --conf spark.sql.catalog.nessie.s3.access-key-id=admin \
  --conf spark.sql.catalog.nessie.s3.secret-access-key=password \
  --conf spark.sql.defaultCatalog=nessie
```

**Run SQL queries:**
```sql
-- Use database
USE streaming;

-- Show tables
SHOW TABLES;

-- Count records
SELECT COUNT(*) FROM api_events;

-- View sample data
SELECT * FROM api_events LIMIT 10;

-- Analyze by user
SELECT user_id, COUNT(*) as posts 
FROM api_events 
GROUP BY user_id 
ORDER BY posts DESC;

-- Records by date
SELECT event_date, COUNT(*) as records
FROM api_events
GROUP BY event_date;

-- Recent records
SELECT event_id, event_time, user_id, title
FROM api_events
ORDER BY event_time DESC
LIMIT 10;

-- Exit
exit;
```

---

## 12. Query Data with Spark SQL (One-liner)

```bash
# Count records
docker exec spark-iceberg spark-sql \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,software.amazon.awssdk:bundle:2.20.18 \
  -e "SELECT COUNT(*) FROM nessie.streaming.api_events"

# View sample data
docker exec spark-iceberg spark-sql \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,software.amazon.awssdk:bundle:2.20.18 \
  -e "SELECT * FROM nessie.streaming.api_events LIMIT 5"

# Top users
docker exec spark-iceberg spark-sql \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,software.amazon.awssdk:bundle:2.20.18 \
  -e "SELECT user_id, COUNT(*) as posts FROM nessie.streaming.api_events GROUP BY user_id ORDER BY posts DESC"
```

---

## 13. Query Data with Trino

```bash
# Open Trino CLI
docker exec -it trino trino
```

**Run SQL queries:**
```sql
-- Show catalogs
SHOW CATALOGS;

-- Use Nessie catalog
USE nessie.streaming;

-- Show tables
SHOW TABLES;

-- Count records
SELECT COUNT(*) FROM api_events;

-- View data
SELECT * FROM api_events
ORDER BY event_time DESC
LIMIT 10;

-- Analyze by user
SELECT user_id, 
       COUNT(*) as posts,
       AVG(title_length) as avg_title_len,
       AVG(body_length) as avg_body_len
FROM api_events
GROUP BY user_id
ORDER BY posts DESC;

-- Exit
quit;
```

---

## 14. Monitoring Commands

```bash
# Check all containers status
docker ps

# Check producer logs
docker logs -f api-producer

# Check Kafka messages
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic api_events \
  --from-beginning \
  --max-messages 10

# Check MinIO files
docker exec minio mc ls --recursive myminio/warehouse/streaming.db/api_events/

# Check topic details
docker exec kafka /opt/kafka/bin/kafka-topics.sh --describe \
  --bootstrap-server localhost:9092 \
  --topic api_events

# Check consumer groups
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --list --bootstrap-server localhost:9092
```

---

## 15. Web Interfaces

Open these URLs in your browser:

| Service | URL | Credentials |
|---------|-----|-------------|
| Kafka UI | http://localhost:8090 | - |
| MinIO Console | http://localhost:9001 | admin/password |
| Spark UI | http://localhost:4040 | - |
| Trino UI | http://localhost:8081 | - |

---

## 16. Stop Streaming Job

In the terminal running the streaming job:
```bash
# Press Ctrl+C to stop
```

---

## 17. Stop All Services

```bash
# Stop all services
docker compose down

# Stop and remove volumes (deletes all data)
docker compose down -v
```

---

## 18. Restart Everything

```bash
# Start services
docker compose up -d

# Wait for services
sleep 20

# Reapply Spark configuration (IMPORTANT!)
docker exec spark-iceberg bash -c 'cat > /opt/spark/conf/spark-defaults.conf << EOF
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.projectnessie.spark.extensions.NessieSparkSessionExtensions
spark.sql.catalog.nessie=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.nessie.catalog-impl=org.apache.iceberg.nessie.NessieCatalog
spark.sql.catalog.nessie.uri=http://nessie:19120/api/v1
spark.sql.catalog.nessie.ref=main
spark.sql.catalog.nessie.warehouse=s3://warehouse/
spark.sql.catalog.nessie.io-impl=org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.nessie.s3.endpoint=http://minio:9000
spark.sql.catalog.nessie.s3.path-style-access=true
spark.sql.catalog.nessie.s3.access-key-id=admin
spark.sql.catalog.nessie.s3.secret-access-key=password
EOF'

# Start streaming job again
docker exec -it spark-iceberg spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,software.amazon.awssdk:bundle:2.20.18,software.amazon.awssdk:url-connection-client:2.20.18 \
  /opt/spark-apps/kafka_to_iceberg.py
```

---

## 19. Troubleshooting Commands

```bash
# Check container logs
docker logs <container-name>

# Check all container logs
docker compose logs

# Restart specific service
docker compose restart <service-name>

# Check Spark configuration
docker exec spark-iceberg cat /opt/spark/conf/spark-defaults.conf

# Check Kafka topics
docker exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# Check MinIO buckets
docker exec minio mc ls myminio

# Check Nessie API
curl http://localhost:19120/api/v1/config

# Check network connectivity
docker exec spark-iceberg ping kafka
docker exec spark-iceberg ping nessie
docker exec spark-iceberg ping minio
```

---

## 20. Quick Reference Commands

### Start Streaming Job
```bash
docker exec -it spark-iceberg spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,software.amazon.awssdk:bundle:2.20.18,software.amazon.awssdk:url-connection-client:2.20.18 \
  /opt/spark-apps/kafka_to_iceberg.py
```

### Interactive Spark SQL
```bash
docker exec -it spark-iceberg spark-sql \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,software.amazon.awssdk:bundle:2.20.18,software.amazon.awssdk:url-connection-client:2.20.18 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.projectnessie.spark.extensions.NessieSparkSessionExtensions \
  --conf spark.sql.catalog.nessie=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.nessie.catalog-impl=org.apache.iceberg.nessie.NessieCatalog \
  --conf spark.sql.catalog.nessie.uri=http://nessie:19120/api/v1 \
  --conf spark.sql.catalog.nessie.ref=main \
  --conf spark.sql.catalog.nessie.warehouse=s3://warehouse/ \
  --conf spark.sql.catalog.nessie.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.nessie.s3.endpoint=http://minio:9000 \
  --conf spark.sql.catalog.nessie.s3.path-style-access=true \
  --conf spark.sql.catalog.nessie.s3.access-key-id=admin \
  --conf spark.sql.catalog.nessie.s3.secret-access-key=password \
  --conf spark.sql.defaultCatalog=nessie
```

### Quick Query
```bash
docker exec spark-iceberg spark-sql \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,software.amazon.awssdk:bundle:2.20.18 \
  -e "SELECT COUNT(*) FROM nessie.streaming.api_events"
```

### Trino CLI
```bash
docker exec -it trino trino
```

### View Kafka Messages
```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic api_events \
  --from-beginning \
  --max-messages 5
```

---

## Success Criteria

After following all steps, you should see:

✅ 8 Docker containers running  
✅ Producer sending data every 5 seconds  
✅ Kafka UI showing messages in topic  
✅ Spark streaming job processing batches every 10 seconds  
✅ Parquet files appearing in MinIO  
✅ SQL queries returning growing record counts  
✅ Data queryable from both Spark SQL and Trino  

---

**Congratulations! You've built a production-grade streaming data lakehouse! 🎉**
