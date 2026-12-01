import os
import random
from datetime import date, timedelta

import psycopg
from dotenv import load_dotenv

load_dotenv()

TOTAL_RECORDS = 100_000
TOTAL_COMPANIES = 1_000

COUNTRIES = ["BR", "US", "DE", "GB", "MX"]

INDUSTRIES = [
    "Technology",
    "Finance",
    "Retail",
    "Manufacturing",
    "Energy",
]

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS financial_records (
    id BIGINT PRIMARY KEY,
    company_id INTEGER NOT NULL,
    company_name VARCHAR(100) NOT NULL,
    country VARCHAR(2) NOT NULL,
    industry VARCHAR(50) NOT NULL,
    revenue NUMERIC(15, 2),
    expenses NUMERIC(15, 2),
    reference_date DATE NOT NULL
);
"""


def generate_records():
    rng = random.Random(42)
    start_date = date(2023, 1, 1)

    companies = {
        company_id: (
            f"Company {company_id:04d}",
            rng.choice(COUNTRIES),
            rng.choice(INDUSTRIES),
        )
        for company_id in range(1, TOTAL_COMPANIES + 1)
    }

    for record_id in range(1, TOTAL_RECORDS + 1):
        company_id = (record_id - 1) % TOTAL_COMPANIES + 1

        name, country, industry = companies[company_id]

        revenue = round(rng.uniform(10_000, 1_000_000), 2)
        expenses = round(revenue * rng.uniform(0.3, 1.2), 2)

        reference_date = start_date + timedelta(
            days=rng.randint(0, 1095)
        )

        yield (
            record_id,
            company_id,
            name,
            country,
            industry,
            revenue,
            expenses,
            reference_date,
        )


def main():
    with psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    ) as conn:
        with conn.cursor() as cursor:
            cursor.execute(CREATE_TABLE)

            cursor.execute(
                "SELECT COUNT(*) FROM financial_records"
            )

            if cursor.fetchone()[0] > 0:
                print("Table already contains data.")
                return

            with cursor.copy(
                "COPY financial_records FROM STDIN"
            ) as copy:
                for record in generate_records():
                    copy.write_row(record)

            cursor.execute(
                "SELECT COUNT(*) FROM financial_records"
            )

            total = cursor.fetchone()[0]

    print(f"Generated {total:,} financial records.")


if __name__ == "__main__":
    main()
