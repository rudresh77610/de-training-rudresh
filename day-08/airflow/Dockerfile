# The Airflow image: the official Airflow 3 image plus two packages.
#   apache-airflow-providers-docker   lets a task start a container (DockerOperator)
#   python-dotenv                     used by the Day 2 API code
# Everything else the API task needs (psycopg2, pydantic, requests) is already in the Airflow image.
# "apache-airflow==3.3.2" is repeated so pip can never change the Airflow version.
FROM apache/airflow:3.3.2
RUN pip install --no-cache-dir "apache-airflow==3.3.2" apache-airflow-providers-docker python-dotenv
