FROM apache/airflow:2.10.3-python3.11

# Airflow stays lightweight: requests, psycopg2-binary, and boto3 are already
# included in the official Airflow 2.10.3 image, so we preserve Airflow's
# exact dependency constraints without installing Spark or data processing libs.
ENV PYTHONPATH=/opt/bankflow
