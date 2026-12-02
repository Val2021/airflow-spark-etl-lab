import os
from time import perf_counter

from airflow_spark_etl_lab.jobs.extract import (
    create_spark_session,
    extract_data,
)
from airflow_spark_etl_lab.jobs.transform import (
    transform_data,
    aggregate_data,
)


def load_data(df, output_path):
    df.write.mode("overwrite").parquet(output_path)

    print(f"Data successfully written to {output_path}")


def main():
    spark = create_spark_session()

    try:
        start = perf_counter()

        bucket = os.environ["S3_BUCKET"]

        # Extract
        df = extract_data(spark, num_partitions=4)

        # Transform
        transformed_df = transform_data(df)
        transformed_df.cache()

        aggregated_df = aggregate_data(transformed_df)

        # Load
        processed_path = (
            f"s3a://{bucket}/processed/financial_records/"
        )

        aggregated_path = (
            f"s3a://{bucket}/aggregated/financial_summary/"
        )

        load_data(transformed_df, processed_path)
        load_data(aggregated_df, aggregated_path)

        elapsed = perf_counter() - start

        print(f"ETL elapsed time: {elapsed:.4f} seconds")

        # Validate
        print("Processed records:")
        print(spark.read.parquet(processed_path).count())

        print("Aggregated records:")
        print(spark.read.parquet(aggregated_path).count())

        transformed_df.unpersist()

        print(f"Spark UI: {spark.sparkContext.uiWebUrl}")
        input("Press Enter to stop Spark...")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
