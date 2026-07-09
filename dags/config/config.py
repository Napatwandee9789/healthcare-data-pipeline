from datetime import timedelta
import os

# Retrieve configurations directly from Environment Variables
PROJECT_ID = os.getenv("PROJECT_ID")
BUCKET_NAME = os.getenv("BUCKET_NAME")
DATASET_NAME = os.getenv("DATASET_NAME")
DBT_DIR = os.getenv("DBT_DIR")


TARGET_TABLES = ["d_icd_diagnoses", "patients", "admissions", "diagnoses_icd"]

default_args = {
    "owner": "khaw",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

TABLE_SCHEMAS = {
    "admissions": [
        {"name": "row_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "subject_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "hadm_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "admittime", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "dischtime", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "deathtime", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "admission_type", "type": "STRING", "mode": "NULLABLE"},
        {"name": "admission_location", "type": "STRING", "mode": "NULLABLE"},
        {"name": "discharge_location", "type": "STRING", "mode": "NULLABLE"},
        {"name": "insurance", "type": "STRING", "mode": "NULLABLE"},
        {"name": "language", "type": "STRING", "mode": "NULLABLE"},
        {"name": "religion", "type": "STRING", "mode": "NULLABLE"},
        {"name": "marital_status", "type": "STRING", "mode": "NULLABLE"},
        {"name": "ethnicity", "type": "STRING", "mode": "NULLABLE"},
        {"name": "edregtime", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "edouttime", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "diagnosis", "type": "STRING", "mode": "NULLABLE"},
        {"name": "hospital_expire_flag", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "has_chartevents_data", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "updated_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
    ],
    "patients": [
        {"name": "row_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "subject_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "gender", "type": "STRING", "mode": "NULLABLE"},
        {"name": "dob", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "dod", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "dod_hosp", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "dod_ssn", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "expire_flag", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "updated_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
    ],
    "d_icd_diagnoses": [
        {"name": "row_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "icd9_code", "type": "STRING", "mode": "NULLABLE"},
        {"name": "short_title", "type": "STRING", "mode": "NULLABLE"},
        {"name": "long_title", "type": "STRING", "mode": "NULLABLE"},
        {"name": "updated_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
    ],
    "diagnoses_icd": [
        {"name": "row_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "subject_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "hadm_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "seq_num", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "icd9_code", "type": "STRING", "mode": "NULLABLE"},
        {"name": "updated_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
    ],
}
