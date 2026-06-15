Markdown

# Smart city Environmental Data Pipeline: A Lambda Architecture

## System Architechture
![System Architecture](image/architecture.png)

##Tech Stack and Tools
* **Infrastructure: Terraform (IaC), Docker Compose for container orchestration.
* **Ingestion & Quality: Apache NiFi (data filtering and validation at the ingestion stage).
* **Streaming / Broker: Apache Kafka.
* **Data Processing: Apache Spark (PySpark)
  * **Real-time (Hot Path): Spark Structured Streaming (5-minute tumbling windows & 10-minute watermarking).
  * **Batch (Cold Path): Spark Batch for global aggregations and standard deviation calculations.
* **Storage (Data Lake): Parquet files (compressed columnar format).

## NiFi Ingestion Flow

![NiFi Pipeline](image/nifi_pipeline_screenshot.png)

To test the NiFi flow: Create a new Process Group on your instance, right-click, choose “Upload Flow Definition,” and select the (image/Nifi_Flow.json) file. Everything is already configured. 

## System Architecture Flow
* **Simulation: I'm pushing weather/IoT data using a Python script (core_pipeline/inject_csv.py)
* **Quality Control (NiFi):Instead of sending the raw data directly to Kafka, I use Apache NiFi to filter out corrupted messages (e.g., missing sensor_id) or outliers (e.g., a temperature below -10°C). The rejected messages are sent to data/errors/ in our case, the data is clean, so there are no errors.
* **Broker (Kafka): Validated data is sent to the sensors_raw topic.
* **Real-Time Processing: Spark Streaming analyzes time windows and generates immediate alerts (in data/alerts/) if a temperature exceeds 35°C.
* **Batch Processing: Spark Batch periodically runs over the complete history to calculate statistics (such as standard deviation) and saves the results in Parquet format (data/parquet/batch/).


## Local Deployment

### 1. Initialize and Apply Infrastructure with Terraform
Since Terraform runs inside a transient Docker container to orchestrate the local environment, execute the following commands in PowerShell from the root directory:
```powershell
# Initialize Terraform
docker run --rm -v ${pwd}:/workspace -w /workspace -v //./pipe/docker_engine://./pipe/docker_engine hashicorp/terraform:latest init

# Apply the infrastructure configuration
docker run --rm -v ${pwd}:/workspace -w /workspace -v //./pipe/docker_engine://./pipe/docker_engine hashicorp/terraform:latest apply -auto-approve

### 2. Run the Ingestion Script
python core_pipeline/inject_csv.py

### 3. Run Spark Streaming (Hot Path)
docker compose exec --user root spark-master /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /workspace/core_pipeline/spark_streaming.py

### 4. Run Spark Batch (Cold Path)
docker compose exec --user root spark-master /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /workspace/core_pipeline/spark_batch.py


