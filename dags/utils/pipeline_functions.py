import os
import pandas as pd
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from config.config import DATASET_NAME, DBT_DIR
from datetime import datetime


def check_for_incremental_data(table_name, **context):
    """Check for new data in Supabase and decide the next workflow branch.

    Retrieves the latest update timestamp from BigQuery,
    counts new rows in Supabase, and determines the next task to execute.

    Args:
        table_name (str): Name of the table to check.
        **context: Airflow context dictionary containing 'ti' (TaskInstance).

    Returns:
        str: The task ID of the next branch to execute.
    """
    bq_hook = BigQueryHook(gcp_conn_id="google_cloud_default")
    bq_hook.use_legacy_sql = False  # Enforce Standard SQL usage

    # Step 1: Get the latest update timestamp (Watermark) from BigQuery
    bq_query = f"SELECT MAX(updated_at) FROM {DATASET_NAME}.{table_name};"
    try:
        bq_result = bq_hook.get_first(bq_query)
        if bq_result and bq_result[0]:
            raw_value = bq_result[0]

            # Convert numeric timestamps (float/int) to datetime string format
            if isinstance(raw_value, (int, float)):
                last_watermark = datetime.fromtimestamp(raw_value).strftime(
                    "%Y-%m-%d %H:%M:%S.%f"
                )
                print(
                    f"INFO: Successfully retrieved MAX(updated_at) for table '{table_name}' from BigQuery: {last_watermark}"
                )
        else:
            last_watermark = "1970-01-01 00:00:00.000000"
            print(
                f"WARNING: MAX(updated_at) not found for table '{table_name}' on BigQuery. Using default watermark: {last_watermark}"
            )
    except Exception as e:
        last_watermark = "1970-01-01 00:00:00.000000"
        print(
            f"WARNING: MAX(updated_at) not found for table '{table_name}' on BigQuery. Using default watermark: {last_watermark}"
        )
        print(f"ERROR: Exception occurred during BigQuery execution: {e}")

    # Step 2: Count newly updated rows in Supabase (PostgreSQL)
    pg_hook = PostgresHook(postgres_conn_id="supabase_conn")
    count_query = f"SELECT COUNT(*) FROM {table_name} WHERE updated_at > '{last_watermark}'::timestamp;"
    new_rows = pg_hook.get_first(count_query)[0]

    # Retrieve TaskInstance from Airflow context for XCom operations
    ti = context["ti"]

    # Step 3: Handle workflow branching based on new data availability
    if new_rows > 0:
        print(f"INFO: Found {new_rows} new rows in table '{table_name}'.")
        ti.xcom_push(key=f"{table_name}_has_delta", value=True)
        ti.xcom_push(key=f"{table_name}_watermark", value=last_watermark)
        # Signal that the dbt task needs to process new delta data
        return f"extract_{table_name}_delta"  # Direct workflow to the data extraction branch

    else:
        print(
            f"INFO: No new data found in table '{table_name}'. Workflow will skip next execution blocks."
        )
        ti.xcom_push(
            key=f"{table_name}_has_delta", value=False
        )  # Signal that the table has no new data for dbt
        return f"skip_dbt_trigger_{table_name}"


def extract_supabase_to_csv(table_name, **context):
    """Extract incremental data from Supabase and save it as a CSV file.

    Retrieves the last watermark timestamp via XCom, queries the newly updated
    rows from the Supabase database, and exports the result to a local directory.

    Args:
        table_name (str): Name of the table to extract data from.
        **context: Airflow context dictionary containing 'ti' (TaskInstance).
    """
    ti = context["ti"]

    # Step 1: Retrieve the last watermark timestamp from the check task via XCom
    last_watermark = ti.xcom_pull(
        task_ids=f"check_{table_name}_delta", key=f"{table_name}_watermark"
    )
    pg_hook = PostgresHook(postgres_conn_id="supabase_conn")

    # Step 2: Query incremental data from Supabase based on the watermark
    extract_query = f"SELECT * FROM {table_name} WHERE updated_at > '{last_watermark}';"
    conn = pg_hook.get_conn()
    df = pd.read_sql(extract_query, conn)

    # Step 3: Define output directory and ensure it exists
    output_dir = "/opt/airflow/data"
    os.makedirs(output_dir, exist_ok=True)
    output_path = f"{output_dir}/{table_name}_delta.csv"

    # Step 4: Export the extracted dataframe to a CSV file
    df.to_csv(output_path, index=False, date_format="%Y-%m-%d %H:%M:%S.%f")


def generate_dbt_command(**context):
    """Dynamically generate a dbt build command based on tables with new data.

    Checks XCom flags for each target table to determine if new delta data exists.
    If new data is found, the corresponding dbt tag is appended to the selection criteria.
    If no tables contain new data, a fallback bash command is returned to skip execution.

    Args:
        **context: Airflow context dictionary containing 'ti' (TaskInstance)
                 and 'target_tables' (list of table names).

    Returns:
        str: A bash command string to execute the specific dbt models or a skip message.
    """
    ti = context["ti"]
    target_tables = context["target_tables"]

    valid_tags = []
    # Step 1: Check XCom flags for each table to detect new delta data
    for table in target_tables:
        has_delta = ti.xcom_pull(
            task_ids=f"check_{table}_delta", key=f"{table}_has_delta"
        )
        if has_delta:
            valid_tags.append(f"tag:{table}")
    # Step 2: Handle fallback case when no new data is detected across all tables
    if not valid_tags:
        return "echo 'INFO: No new data detected for any target tables today. Skipping dbt execution.'"

    # Step 3: Combine valid tags into a single selection string
    tags_to_select = " ".join(valid_tags)

    # Step 4: Construct the final dbt execution command
    cmd = (
        f"cd {DBT_DIR} && "
        f"dbt build --select {tags_to_select} "
        f"--profiles-dir /home/airflow/.dbt"
    )

    print("INFO: valid_tags: ", valid_tags)
    print("INFO: tags_to_select: ", tags_to_select)
    print("INFO: Generated command: ", cmd)

    return f"cd {DBT_DIR} && dbt build --select {tags_to_select} --profiles-dir /home/airflow/.dbt"
