from pyspark.sql import functions as F

from airflow_spark_etl_lab.jobs.extract import (
    create_spark_session,
    extract_data,
)


def transform_data(df):
    return (
        df.filter(
            F.col("revenue").isNotNull()
            & F.col("expenses").isNotNull()
            & (F.col("revenue") > 0)
            & (F.col("expenses") >= 0)
        )
        .withColumn(
            "profit",
            F.col("revenue") - F.col("expenses"),
        )
        .withColumn(
            "profit_margin",
            F.round(
                F.col("profit") / F.col("revenue") * 100,
                2,
            ),
        )
        .withColumn(
            "financial_status",
            F.when(F.col("profit") > 0, "Profitable")
            .when(F.col("profit") < 0, "Loss")
            .otherwise("Break-even"),
        )
        .withColumn(
            "year",
            F.year("reference_date"),
        )
    )


def aggregate_data(df):
    return (
        df.groupBy("country", "industry", "year")
        .agg(
            F.count("*").alias("total_records"),
            F.countDistinct("company_id").alias("total_companies"),
            F.sum("revenue").alias("total_revenue"),
            F.sum("expenses").alias("total_expenses"),
            F.sum("profit").alias("total_profit"),
            F.round(
                F.avg("profit_margin"), 2
            ).alias("avg_profit_margin"),
        )
    )


def main():
    spark = create_spark_session()

    try:
        df = extract_data(spark, num_partitions=4)

        transformed_df = transform_data(df)
        transformed_df.cache()

        print("Transformed records:")
        transformed_df.show(5, truncate=False)

        aggregated_df = aggregate_data(transformed_df)

        print("Aggregated records:")
        aggregated_df.show(10, truncate=False)

        print("Transformed schema:")
        transformed_df.printSchema()

        print(f"Spark UI: {spark.sparkContext.uiWebUrl}")

        input("Press Enter to stop Spark...")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
