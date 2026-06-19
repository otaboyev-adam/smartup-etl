FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq-dev gcc && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow

# ETL loyiha kutubxonalari
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# ETL kodini konteynerga ko'chirish
COPY . /opt/airflow/smartup_etl/
