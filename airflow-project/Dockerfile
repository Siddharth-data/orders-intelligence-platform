FROM apache/airflow:3.3.1

RUN pip install --no-cache-dir \
    "apache-airflow==3.3.1" \
    "apache-airflow-providers-google==22.3.0" \
    --constraint "${HOME}/constraints.txt"
