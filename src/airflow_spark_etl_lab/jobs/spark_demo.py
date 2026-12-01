from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder
        .appName("SparkDemo")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )

    try:
        data = [
            (1, "Company A", 1500.0),
            (2, "Company B", 2300.0),
            (3, "Company C", 1800.0),
        ]

        columns = ["id", "company", "revenue"]

        df = spark.createDataFrame(data, columns)

        df.show()
        df.printSchema()

        print(f"Partitions: {df.rdd.getNumPartitions()}")
        print(f"Spark UI: {spark.sparkContext.uiWebUrl}")
        input("Press Enter to stop Spark...")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
