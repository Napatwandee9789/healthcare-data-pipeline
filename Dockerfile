FROM apache/airflow:3.2.2
COPY requirements.txt /
RUN pip install --no-cache-dir -r /requirements.txt
USER airflow
RUN mkdir -p /home/airflow/.dbt
COPY profiles.yml /home/airflow/.dbt/profiles.yml