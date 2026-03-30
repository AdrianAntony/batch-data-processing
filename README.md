# Batch Processing Data Architecture - Car Price Prediction

## Overview
A batch-processing data infrastructure for a car price prediction machine learning application. The system ingests car data, processes it through a pipeline of microservices, and stores the results for ML consumption.

## Architecture
The system consists of the following microservices, all containerized with Docker:

| Service | Technology | Purpose |
|---------|-----------|---------|
| Zookeeper | Apache Zookeeper | Kafka coordination |
| Kafka | Apache Kafka | Data ingestion and message brokering |
| Namenode | Apache Hadoop HDFS | Distributed storage master |
| Datanode | Apache Hadoop HDFS | Distributed storage worker |
| Spark Master | Apache Spark | Batch processing coordinator |
| Spark Worker | Apache Spark | Batch processing executor |
| Kafka Producer | Python + kafka-python | Reads CSV data and publishes to Kafka |
| Spark Processor | PySpark | Consumes, cleans, transforms, and aggregates data |
| Scheduler | Python + schedule | Triggers periodic batch processing |

## Data Flow
1. **Ingestion**: Kafka Producer reads `CarPrice_Assignment.csv` and publishes each record to a Kafka topic
2. **Processing**: Spark Processor consumes from Kafka, performs data cleaning, feature engineering, and aggregation
3. **Storage**: Processed data is stored in HDFS as Parquet files
4. **Scheduling**: Scheduler triggers the pipeline at regular intervals

## Project Structure
```
Batch_processing/
    docker-compose.yml
    CarPrice_Assignment.csv
    data/
        CarPrice_Assignment.csv
    kafka/
        Dockerfile
        producer.py
        requirements.txt
    spark/
        Dockerfile
        batch_processor.py
        requirements.txt
    scheduler/
        Dockerfile
        scheduler.py
        requirements.txt
```

## Prerequisites
- Docker and Docker Compose installed
- At least 8 GB of RAM available for Docker

## How to Run

### Start all services
```bash
docker-compose up --build -d
```

### Check service status
```bash
docker-compose ps
```

### View logs
```bash
docker-compose logs kafka-producer
docker-compose logs spark-processor
docker-compose logs scheduler
```

### Check HDFS for processed data
```bash
docker-compose exec namenode hdfs dfs -ls /data/processed/
docker-compose exec namenode hdfs dfs -ls /data/aggregated/
```

### Access web UIs
- Hadoop NameNode: http://localhost:9870
- Spark Master: http://localhost:8080

### Stop all services
```bash
docker-compose down
```

### Remove all data and start fresh
```bash
docker-compose down -v
```

## Data Processing Pipeline

### Data Cleaning
- Removes rows with null prices
- Normalizes text fields to lowercase
- Fixes data type inconsistencies
- Handles negative symboling values

### Feature Engineering
- Extracts brand name from CarName
- Fixes common brand name typos
- Calculates power-to-weight ratio
- Calculates average fuel efficiency
- Categorizes fuel efficiency (high/medium/low)
- Categorizes price range (luxury/mid_range/budget)

### Data Aggregation
- Average price statistics by brand
- Average price statistics by fuel type
- Average price statistics by body type
- Combined brand and fuel type statistics

## Reliability, Scalability, and Maintainability
- **Reliability**: Kafka message durability, HDFS fault-tolerant storage, Docker restart policies, health checks
- **Scalability**: Kafka partitions, Spark workers, HDFS datanodes can all be scaled horizontally
- **Maintainability**: Microservices architecture, Infrastructure as Code via docker-compose, version controlled

## Data Security and Governance
- Services communicate on an internal Docker network
- HDFS access restricted to internal network only
- Data lineage tracked via ingestion timestamps and batch IDs
- Schema enforcement through Parquet format

## Dataset
Car Price Prediction dataset from Kaggle containing 206 records with 26 features including engine specifications, fuel type, body type, and pricing information.
