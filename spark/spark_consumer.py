import logging
import os

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json, isnan
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "transaction-events")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "analytics")
POSTGRES_USER = os.getenv("POSTGRES_USER", "analytics_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "analytics_password")


event_schema = StructType(
    [
        StructField("source_event_id", IntegerType(), True),
        StructField("user_id", IntegerType(), True),
        StructField("total", DoubleType(), True),
        StructField("discounted_total", DoubleType(), True),
        StructField("total_products", IntegerType(), True),
        StructField("total_quantity", IntegerType(), True),
        StructField("source_url", StringType(), True),
        StructField("fetched_at", StringType(), True),
    ]
)


def write_batch_to_postgres(batch_df: DataFrame, batch_id: int) -> None:
    rows = batch_df.select(
        "source_event_id",
        "user_id",
        "total",
        "discounted_total",
        "total_products",
        "total_quantity",
        "processed_timestamp",
    ).collect()

    if not rows:
        logging.info("Batch %s has no valid rows to write", batch_id)
        return

    records = [tuple(row) for row in rows]

    insert_sql = """
        INSERT INTO analytics_events (
            source_event_id,
            user_id,
            total,
            discounted_total,
            total_products,
            total_quantity,
            processed_timestamp
        ) VALUES %s
    """

    connection = psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )

    try:
        with connection:
            with connection.cursor() as cursor:
                execute_values(cursor, insert_sql, records)
        logging.info("Batch %s wrote %s rows to PostgreSQL", batch_id, len(records))
    finally:
        connection.close()


def main() -> None:
    logging.info("Starting Spark consumer for Kafka topic %s", KAFKA_TOPIC)

    spark = (
        SparkSession.builder.appName("RealtimePipelineSparkConsumer")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_events = kafka_stream.select(
        from_json(col("value").cast("string"), event_schema).alias("event")
    ).select("event.*")

    max_numeric_value = 9_999_999_999.99

    clean_events = (
        parsed_events.filter(col("source_event_id").isNotNull())
        .filter(
            col("total").isNotNull()
            & ~isnan(col("total"))
            & (col("total") >= 0)
            & (col("total") <= max_numeric_value)
        )
        .filter(
            col("discounted_total").isNull()
            | (
                ~isnan(col("discounted_total"))
                & (col("discounted_total") >= 0)
                & (col("discounted_total") <= max_numeric_value)
            )
        )
        .filter(col("total_products").isNull() | (col("total_products") >= 0))
        .filter(col("total_quantity").isNull() | (col("total_quantity") >= 0))
        .withColumn("processed_timestamp", current_timestamp())
    )

    query = (
        clean_events.writeStream.foreachBatch(write_batch_to_postgres)
        .outputMode("append")
        .option("checkpointLocation", "/tmp/spark-checkpoints/transaction-events-postgres")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()