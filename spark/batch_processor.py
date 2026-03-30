import os
import sys
import time
import json
import socket
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, FloatType
)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "car-prices")
HDFS_URL = os.environ.get("HDFS_URL", "hdfs://namenode:8020")

MAX_RETRIES = 30
RETRY_DELAY = 5

### Schema definition for the car price dataset
CAR_SCHEMA = StructType([
    StructField("car_ID", StringType(), True),
    StructField("symboling", StringType(), True),
    StructField("CarName", StringType(), True),
    StructField("fueltype", StringType(), True),
    StructField("aspiration", StringType(), True),
    StructField("doornumber", StringType(), True),
    StructField("carbody", StringType(), True),
    StructField("drivewheel", StringType(), True),
    StructField("enginelocation", StringType(), True),
    StructField("wheelbase", StringType(), True),
    StructField("carlength", StringType(), True),
    StructField("carwidth", StringType(), True),
    StructField("carheight", StringType(), True),
    StructField("curbweight", StringType(), True),
    StructField("enginetype", StringType(), True),
    StructField("cylindernumber", StringType(), True),
    StructField("enginesize", StringType(), True),
    StructField("fuelsystem", StringType(), True),
    StructField("boreratio", StringType(), True),
    StructField("stroke", StringType(), True),
    StructField("compressionratio", StringType(), True),
    StructField("horsepower", StringType(), True),
    StructField("peakrpm", StringType(), True),
    StructField("citympg", StringType(), True),
    StructField("highwaympg", StringType(), True),
    StructField("price", StringType(), True),
    StructField("ingestion_timestamp", StringType(), True),
    StructField("batch_id", StringType(), True),
])


def consume_from_kafka():
    """Consume all messages from Kafka topic with retry logic."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id="spark-batch-processor",
                value_deserializer=lambda x: json.loads(x.decode("utf-8")),
                consumer_timeout_ms=30000
            )
            print(f"Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")

            records = []
            for message in consumer:
                records.append(message.value)

            consumer.close()
            print(f"Consumed {len(records)} records from topic '{KAFKA_TOPIC}'")
            return records

        except NoBrokersAvailable:
            print(f"Attempt {attempt}/{MAX_RETRIES}: Kafka not available, retrying in {RETRY_DELAY}s...")
            time.sleep(RETRY_DELAY)

    print("Failed to connect to Kafka after maximum retries")
    sys.exit(1)


def create_spark_session():
    """Initialize Spark session with HDFS configuration."""
    spark = SparkSession.builder \
        .appName("CarPriceBatchProcessor") \
        .config("spark.hadoop.fs.defaultFS", HDFS_URL) \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    print("Spark session created")
    return spark


def cast_columns(df):
    """Cast string columns to proper numeric types."""
    df = df.withColumn("car_ID", F.col("car_ID").cast(IntegerType()))
    df = df.withColumn("symboling", F.col("symboling").cast(IntegerType()))
    df = df.withColumn("wheelbase", F.col("wheelbase").cast(FloatType()))
    df = df.withColumn("carlength", F.col("carlength").cast(FloatType()))
    df = df.withColumn("carwidth", F.col("carwidth").cast(FloatType()))
    df = df.withColumn("carheight", F.col("carheight").cast(FloatType()))
    df = df.withColumn("curbweight", F.col("curbweight").cast(IntegerType()))
    df = df.withColumn("enginesize", F.col("enginesize").cast(IntegerType()))
    df = df.withColumn("boreratio", F.col("boreratio").cast(FloatType()))
    df = df.withColumn("stroke", F.col("stroke").cast(FloatType()))
    df = df.withColumn("compressionratio", F.col("compressionratio").cast(FloatType()))
    df = df.withColumn("horsepower", F.col("horsepower").cast(IntegerType()))
    df = df.withColumn("peakrpm", F.col("peakrpm").cast(IntegerType()))
    df = df.withColumn("citympg", F.col("citympg").cast(IntegerType()))
    df = df.withColumn("highwaympg", F.col("highwaympg").cast(IntegerType()))
    df = df.withColumn("price", F.col("price").cast(FloatType()))
    return df


def clean_data(df):
    """Data cleaning: handle nulls, normalize text fields, fix data types."""
    print("Starting data cleaning...")

    ### Drop rows with null prices
    cleaned = df.dropna(subset=["price"])

    ### Normalize string columns to lowercase
    string_columns = ["CarName", "fueltype", "aspiration", "doornumber",
                       "carbody", "drivewheel", "enginelocation",
                       "enginetype", "cylindernumber", "fuelsystem"]

    for col in string_columns:
        cleaned = cleaned.withColumn(col, F.lower(F.col(col)))

    ### Remove leading/trailing whitespace from CarName
    cleaned = cleaned.withColumn("CarName", F.trim(F.col("CarName")))

    ### Replace negative symboling values with 0
    cleaned = cleaned.withColumn(
        "symboling",
        F.when(F.col("symboling") < 0, 0).otherwise(F.col("symboling"))
    )

    print(f"Data cleaning complete. Rows after cleaning: {cleaned.count()}")
    return cleaned


def feature_engineering(df):
    """Extract new features from existing columns."""
    print("Starting feature engineering...")

    ### Extract brand name from CarName
    featured = df.withColumn(
        "brand",
        F.lower(F.split(F.col("CarName"), " ").getItem(0))
    )

    ### Fix common brand name typos
    brand_mapping = {
        "maxda": "mazda",
        "porcshce": "porsche",
        "toyouta": "toyota",
        "vokswagen": "volkswagen",
        "vw": "volkswagen"
    }
    for wrong, correct in brand_mapping.items():
        featured = featured.withColumn(
            "brand",
            F.when(F.col("brand") == wrong, correct).otherwise(F.col("brand"))
        )

    ### Calculate power-to-weight ratio
    featured = featured.withColumn(
        "power_to_weight",
        F.round(F.col("horsepower") / F.col("curbweight") * 1000, 2)
    )

    ### Calculate average fuel efficiency
    featured = featured.withColumn(
        "avg_mpg",
        F.round((F.col("citympg") + F.col("highwaympg")) / 2, 1)
    )

    ### Categorize fuel efficiency
    featured = featured.withColumn(
        "efficiency_category",
        F.when(F.col("avg_mpg") >= 35, "high")
        .when(F.col("avg_mpg") >= 25, "medium")
        .otherwise("low")
    )

    ### Categorize price range
    featured = featured.withColumn(
        "price_category",
        F.when(F.col("price") >= 30000, "luxury")
        .when(F.col("price") >= 15000, "mid_range")
        .otherwise("budget")
    )

    print("Feature engineering complete")
    return featured


def aggregate_data(df):
    """Generate aggregated datasets for ML consumption."""
    print("Starting data aggregation...")

    ### Average price by brand
    brand_agg = df.groupBy("brand").agg(
        F.round(F.avg("price"), 2).alias("avg_price"),
        F.count("*").alias("count"),
        F.round(F.min("price"), 2).alias("min_price"),
        F.round(F.max("price"), 2).alias("max_price"),
        F.round(F.avg("horsepower"), 2).alias("avg_horsepower"),
        F.round(F.avg("avg_mpg"), 1).alias("avg_fuel_efficiency")
    )

    ### Average price by fuel type
    fuel_agg = df.groupBy("fueltype").agg(
        F.round(F.avg("price"), 2).alias("avg_price"),
        F.count("*").alias("count"),
        F.round(F.avg("horsepower"), 2).alias("avg_horsepower"),
        F.round(F.avg("enginesize"), 2).alias("avg_enginesize")
    )

    ### Average price by body type
    body_agg = df.groupBy("carbody").agg(
        F.round(F.avg("price"), 2).alias("avg_price"),
        F.count("*").alias("count"),
        F.round(F.avg("curbweight"), 2).alias("avg_weight"),
        F.round(F.avg("avg_mpg"), 1).alias("avg_fuel_efficiency")
    )

    ### Price statistics by brand and fuel type combination
    brand_fuel_agg = df.groupBy("brand", "fueltype").agg(
        F.round(F.avg("price"), 2).alias("avg_price"),
        F.count("*").alias("count")
    )

    print("Data aggregation complete")
    return brand_agg, fuel_agg, body_agg, brand_fuel_agg


def wait_for_hdfs():
    """Wait for HDFS namenode to be reachable via socket."""
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5)
            result = sock.connect_ex(("namenode", 8020))
            sock.close()
            if result == 0:
                print("HDFS namenode is reachable")
                return True
        except Exception:
            pass
        print(f"Attempt {attempt}/{MAX_RETRIES}: HDFS not available, retrying in {RETRY_DELAY}s...")
        time.sleep(RETRY_DELAY)

    print("HDFS not available after maximum retries, writing to local storage")
    return False


def save_to_storage(df, path, description, use_hdfs):
    """Save DataFrame as Parquet files to HDFS or local storage."""
    if use_hdfs:
        full_path = f"{HDFS_URL}{path}"
    else:
        full_path = f"/tmp{path}"

    try:
        df.write.mode("overwrite").parquet(full_path)
        print(f"Saved {description} to {full_path}")
    except Exception as e:
        local_path = f"/tmp{path}"
        print(f"Write failed for {description} at {full_path}: {e}")
        print(f"Falling back to local storage: {local_path}")
        df.write.mode("overwrite").parquet(local_path)


def main():
    print("="*60)
    print("Starting Spark Batch Processor")
    print("="*60)

    ### Step 1: Consume data from Kafka
    records = consume_from_kafka()
    if not records:
        print("No records found in Kafka. Exiting.")
        sys.exit(0)

    ### Step 2: Create Spark session
    spark = create_spark_session()

    ### Step 3: Create DataFrame from consumed records
    json_strings = [json.dumps(r) for r in records]
    rdd = spark.sparkContext.parallelize(json_strings)
    raw_df = spark.read.json(rdd, schema=CAR_SCHEMA)

    ### Step 4: Cast string columns to proper numeric types
    raw_df = cast_columns(raw_df)
    print(f"Created DataFrame with {raw_df.count()} rows and {len(raw_df.columns)} columns")
    raw_df.printSchema()

    ### Step 5: Data cleaning
    cleaned_df = clean_data(raw_df)

    ### Step 6: Feature engineering
    featured_df = feature_engineering(cleaned_df)

    ### Step 7: Data aggregation
    brand_agg, fuel_agg, body_agg, brand_fuel_agg = aggregate_data(featured_df)

    ### Step 8: Check HDFS availability
    hdfs_available = wait_for_hdfs()

    ### Step 9: Save processed data
    save_to_storage(featured_df, "/data/processed/car_prices_cleaned", "cleaned car prices", hdfs_available)
    save_to_storage(brand_agg, "/data/aggregated/brand_statistics", "brand statistics", hdfs_available)
    save_to_storage(fuel_agg, "/data/aggregated/fuel_type_statistics", "fuel type statistics", hdfs_available)
    save_to_storage(body_agg, "/data/aggregated/body_type_statistics", "body type statistics", hdfs_available)
    save_to_storage(brand_fuel_agg, "/data/aggregated/brand_fuel_statistics", "brand-fuel statistics", hdfs_available)

    ### Step 10: Display sample results
    print("\n" + "="*60)
    print("PROCESSING RESULTS SUMMARY")
    print("="*60)

    print("\nCleaned Data Sample (5 rows):")
    featured_df.select("car_ID", "brand", "CarName", "fueltype", "price",
                       "power_to_weight", "efficiency_category", "price_category").show(5, truncate=False)

    print("\nBrand Statistics:")
    brand_agg.orderBy(F.desc("avg_price")).show(10, truncate=False)

    print("\nFuel Type Statistics:")
    fuel_agg.show(truncate=False)

    print("\nBody Type Statistics:")
    body_agg.show(truncate=False)

    spark.stop()
    print("\nBatch processing complete")


if __name__ == "__main__":
    main()
