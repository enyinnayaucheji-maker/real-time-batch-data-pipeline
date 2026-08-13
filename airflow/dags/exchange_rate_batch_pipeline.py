from datetime import datetime
import os

import pandas as pd
import clickhouse_connect

from airflow import DAG
from airflow.operators.python import PythonOperator


CSV_PATH = "/opt/airflow/data/batch/eurofxref-hist.csv"
CLICKHOUSE_DATABASE = "mini_pipeline"
CLICKHOUSE_TABLE = "bronze_exchange_rates"


def check_csv_file():
    """Confirm that Airflow can read the ECB CSV file."""

    df = pd.read_csv(CSV_PATH)

    print(f"CSV file found: {CSV_PATH}")
    print(f"Number of rows: {len(df)}")
    print(f"Number of columns: {len(df.columns)}")
    print("First five rows:")
    print(df.head())


def load_to_bronze():
    """Transform the ECB CSV and load all rows into ClickHouse Bronze."""

    print("Loading data into Bronze layer...")

    # --------------------------------------------------
    # 1. Read the CSV file
    # --------------------------------------------------
    df = pd.read_csv(CSV_PATH)

    print(f"CSV file found: {CSV_PATH}")
    print(f"Rows loaded from CSV: {len(df)}")
    print(f"Columns before cleaning: {len(df.columns)}")

    # --------------------------------------------------
    # 2. Remove empty columns such as Unnamed: 42
    # --------------------------------------------------
    df = df.loc[:, ~df.columns.str.startswith("Unnamed")]

    print(f"Columns after cleaning: {len(df.columns)}")

    # --------------------------------------------------
    # 3. Convert the wide dataset into long format
    # --------------------------------------------------
    melted_df = df.melt(
        id_vars=["Date"],
        var_name="currency",
        value_name="exchange_rate",
    )

    print(f"Rows after melting: {len(melted_df)}")
    print(f"Columns after melting: {len(melted_df.columns)}")

    # --------------------------------------------------
    # 4. Rename and prepare columns for ClickHouse
    # --------------------------------------------------
    melted_df = melted_df.rename(
        columns={"Date": "rate_date"}
    )

    # Convert the date values to Python date objects
    melted_df["rate_date"] = pd.to_datetime(
        melted_df["rate_date"],
        errors="raise",
    ).dt.date

    # Clean the currency codes
    melted_df["currency"] = (
        melted_df["currency"]
        .astype(str)
        .str.strip()
    )

    # Convert exchange rates to numeric values
    # Invalid or empty values become NaN
    melted_df["exchange_rate"] = pd.to_numeric(
        melted_df["exchange_rate"],
        errors="coerce",
    )

    # Add the source filename
    melted_df["source_file"] = os.path.basename(CSV_PATH)

    # Keep the columns in the same order as the ClickHouse table
    melted_df = melted_df[
        [
            "rate_date",
            "currency",
            "exchange_rate",
            "source_file",
        ]
    ]

    print("\nFirst 15 rows prepared for ClickHouse:")
    print(melted_df.head(15))

    print("\nColumn names prepared for ClickHouse:")
    print(melted_df.columns.tolist())

    print(f"\nRows ready for ClickHouse: {len(melted_df)}")

    # --------------------------------------------------
    # 5. Read ClickHouse connection settings
    # --------------------------------------------------
    clickhouse_host = os.getenv(
        "CLICKHOUSE_HOST",
        "clickhouse",
    )

    clickhouse_port = int(
        os.getenv(
            "CLICKHOUSE_PORT",
            "8123",
        )
    )

    clickhouse_user = os.getenv(
        "CLICKHOUSE_USER",
        "airflow",
    )

    clickhouse_password = os.getenv(
        "CLICKHOUSE_PASSWORD",
        "airflow_password",
    )

    clickhouse_database = os.getenv(
        "CLICKHOUSE_DATABASE",
        CLICKHOUSE_DATABASE,
    )

    print(f"ClickHouse host: {clickhouse_host}")
    print(f"ClickHouse port: {clickhouse_port}")
    print(f"ClickHouse user: {clickhouse_user}")
    print(f"ClickHouse database: {clickhouse_database}")

    # --------------------------------------------------
    # 6. Connect to ClickHouse
    # --------------------------------------------------
    client = clickhouse_connect.get_client(
        host=clickhouse_host,
        port=clickhouse_port,
        username=clickhouse_user,
        password=clickhouse_password,
        database=clickhouse_database,
    )

    print("Connected to ClickHouse successfully.")

    # --------------------------------------------------
    # 7. Test the ClickHouse connection
    # --------------------------------------------------
    connection_test = client.query(
        "SELECT 1"
    ).result_rows[0][0]

    if connection_test != 1:
        raise ConnectionError(
            "ClickHouse connection test failed."
        )

    print("ClickHouse connection test passed.")

    # --------------------------------------------------
    # 8. Check the table before inserting
    # --------------------------------------------------
    table_exists_result = client.query(
        f"""
        EXISTS TABLE
        {clickhouse_database}.{CLICKHOUSE_TABLE}
        """
    ).result_rows[0][0]

    if table_exists_result != 1:
        raise RuntimeError(
            f"Table {clickhouse_database}."
            f"{CLICKHOUSE_TABLE} does not exist."
        )

    print(
        f"Confirmed that table "
        f"{clickhouse_database}.{CLICKHOUSE_TABLE} exists."
    )

    # --------------------------------------------------
    # 9. Insert all rows in batches
    # --------------------------------------------------
    batch_size = 50_000
    total_rows = len(melted_df)

    print(
        f"Starting insert of {total_rows} rows "
        f"in batches of {batch_size}."
    )

    for start_position in range(
        0,
        total_rows,
        batch_size,
    ):
        end_position = min(
            start_position + batch_size,
            total_rows,
        )

        batch_df = melted_df.iloc[
            start_position:end_position
        ].copy()

        client.insert_df(
            table=CLICKHOUSE_TABLE,
            df=batch_df,
            column_names=[
                "rate_date",
                "currency",
                "exchange_rate",
                "source_file",
            ],
        )

        print(
            f"Inserted rows "
            f"{start_position + 1} to {end_position} "
            f"of {total_rows}."
        )

    # --------------------------------------------------
    # 10. Verify the ClickHouse row count
    # --------------------------------------------------
    result = client.query(
        f"""
        SELECT COUNT(*)
        FROM {clickhouse_database}.{CLICKHOUSE_TABLE}
        """
    )

    bronze_row_count = result.result_rows[0][0]

    print(
        f"Bronze table now contains "
        f"{bronze_row_count} rows."
    )

    print(
        f"Successfully inserted all {total_rows} rows "
        f"into {CLICKHOUSE_TABLE}."
    )

    # --------------------------------------------------
    # 11. Close the ClickHouse connection
    # --------------------------------------------------
    client.close()

    print("ClickHouse connection closed.")


default_args = {
    "owner": "Maurice",
    "retries": 1,
}


with DAG(
    dag_id="exchange_rate_batch_pipeline",
    default_args=default_args,
    description=(
        "Load ECB exchange rate CSV "
        "into ClickHouse Bronze"
    ),
    start_date=datetime(2026, 7, 23),
    schedule=None,
    catchup=False,
    tags=[
        "batch",
        "exchange-rates",
        "clickhouse",
    ],
) as dag:

    check_csv_task = PythonOperator(
        task_id="check_csv_file",
        python_callable=check_csv_file,
    )

    load_to_bronze_task = PythonOperator(
        task_id="load_to_bronze",
        python_callable=load_to_bronze,
    )

    check_csv_task >> load_to_bronze_task