from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.transfers.local_to_gcs import (
    LocalFilesystemToGCSOperator,
)
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)

# ดึงค่าคอนฟิกจากไฟล์ตั้งค่าของคุณ
from config.config import (
    PROJECT_ID,
    BUCKET_NAME,
    DATASET_NAME,
    TARGET_TABLES,
    TABLE_SCHEMAS,
    default_args,
)
from utils.pipeline_functions import (
    check_for_incremental_data,
    extract_supabase_to_csv,
    generate_dbt_command,
)

with DAG(
    dag_id="healthcare_data_pipeline",
    start_date=datetime(2026, 6, 1),
    schedule="@daily",
    catchup=False,
    template_searchpath=["/opt/airflow/dags/sql"],
    default_args=default_args,
) as dag:
    # A central point to wait for all table tasks to finish (succeeded or skipped)
    wait_for_all_el = EmptyOperator(
        task_id="wait_for_all_el",
        trigger_rule="all_done",  # Wait for all branches to finish execution
    )
    last_el_tasks = []

    for table in TARGET_TABLES:
        # 1. Main check task to see if there is new data
        check_data = BranchPythonOperator(
            task_id=f"check_{table}_delta",
            python_callable=check_for_incremental_data,
            op_kwargs={"table_name": table},
        )

        # [Green Branch - Runs when new data is found]
        extract_from_supabase = PythonOperator(
            task_id=f"extract_{table}_delta",
            python_callable=extract_supabase_to_csv,
            op_kwargs={"table_name": table},
        )

        upload_to_gcs = LocalFilesystemToGCSOperator(
            task_id=f"upload_{table}_to_gcs",
            src=f"/opt/airflow/data/{table}_delta.csv",
            dst=f"raw/{table}_delta.csv",
            bucket=BUCKET_NAME,
            gcp_conn_id="google_cloud_default",
        )

        load_to_bigquery = GCSToBigQueryOperator(
            task_id=f"load_{table}_to_bigquery",
            bucket=BUCKET_NAME,
            source_objects=[f"raw/{table}_delta.csv"],
            destination_project_dataset_table=f"{PROJECT_ID}.{DATASET_NAME}.{table}",
            source_format="CSV",
            skip_leading_rows=1,
            write_disposition="WRITE_APPEND",
            autodetect=False if table in TABLE_SCHEMAS else True,
            schema_fields=TABLE_SCHEMAS.get(table, None),
            gcp_conn_id="google_cloud_default",
        )

        # [Pink Branch - Runs when there is no new data]
        skip_dbt_trigger = EmptyOperator(task_id=f"skip_dbt_trigger_{table}")

        # Connect tasks for each table branch inside the loop
        check_data >> extract_from_supabase >> upload_to_gcs >> load_to_bigquery
        check_data >> skip_dbt_trigger

        # Collect the last task of both branches to use outside the loop
        last_el_tasks.extend([load_to_bigquery, skip_dbt_trigger])

    # 2. Task to create the dbt command dynamically
    build_dbt_cmd = PythonOperator(
        task_id="build_dbt_command",
        python_callable=generate_dbt_command,
        op_kwargs={"target_tables": TARGET_TABLES},
    )

    # 3. Task to run the dbt command
    run_dbt_dynamic = BashOperator(
        task_id="run_dbt_dynamic",
        bash_command="{{ ti.xcom_pull(task_ids='build_dbt_command') }}",
    )

    # Connect all table tasks to the dbt tasks
    last_el_tasks >> wait_for_all_el >> build_dbt_cmd >> run_dbt_dynamic
