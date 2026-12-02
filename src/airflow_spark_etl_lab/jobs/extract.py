import os
from time import perf_counter

from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv()


def create_spark_session():
    return (
        SparkSession.builder
        .appName("PostgreSQLExtraction")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config(
            "spark.jars.packages",
            ",".join([
                "org.postgresql:postgresql:42.7.5",
                "org.apache.hadoop:hadoop-aws:3.4.1",
            ]),
        )
        .config(
            "spark.hadoop.fs.s3a.endpoint.region",
            "us-east-1",
        )
        .getOrCreate()
    )


def extract_data(spark, num_partitions=1):
    host = os.environ["POSTGRES_HOST"]
    port = os.environ["POSTGRES_PORT"]
    database = os.environ["POSTGRES_DB"]

    jdbc_url = f"jdbc:postgresql://{host}:{port}/{database}"

    return (
        spark.read
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", "financial_records")
        .option("user", os.environ["POSTGRES_USER"])
        .option("password", os.environ["POSTGRES_PASSWORD"])
        .option("driver", "org.postgresql.Driver")
        .option("fetchsize", "10000")
        .option("partitionColumn", "id")
        .option("lowerBound", "1")
        .option("upperBound", "100001")
        .option("numPartitions", str(num_partitions))
        .load()
    )


def main():
    spark = create_spark_session()

    try:
        start = perf_counter()

        df = extract_data(spark, num_partitions=4)
        df.cache()

        total = df.count()

        elapsed = perf_counter() - start

        print(f"Total records: {total:,}")
        print(f"Partitions: {df.rdd.getNumPartitions()}")
        print(f"Elapsed time: {elapsed:.4f} seconds")
        print(f"Throughput: {total / elapsed:,.2f} records/s")

        df.show(5, truncate=False)
        df.printSchema()

        print(f"Spark UI: {spark.sparkContext.uiWebUrl}")

        input("Press Enter to stop Spark...")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
