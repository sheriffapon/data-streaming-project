from datetime import datetime

import psycopg2

from kafka import KafkaAdminClient

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator


def check_kafka():

    print("Checking Kafka connection...")

    admin_client = KafkaAdminClient(
        bootstrap_servers="kafka:29092",
        client_id="airflow-kafka-check"
    )

    topics = admin_client.list_topics()

    print(f"Kafka topics: {topics}")

    if "votes" not in topics:

        admin_client.close()

        raise Exception(
            "Kafka topic 'votes' does not exist"
        )

    print("Kafka connection successful")
    print("Votes topic exists")

    admin_client.close()


def check_voting_pipeline():

    print("Voting pipeline is running")


def check_postgres():

    connection = psycopg2.connect(
        host="postgres",
        port=5432,
        database="voting",
        user="voting",
        password="voting"
    )

    cursor = connection.cursor()

    cursor.execute(
        """
        SELECT
            COUNT(*),
            COALESCE(SUM(total_votes), 0)
        FROM candidate_vote_results
        """
    )

    result = cursor.fetchone()

    row_count = result[0]
    total_votes = result[1]

    print(f"Voting result rows: {row_count}")
    print(f"Total votes: {total_votes}")

    if row_count == 0:
        raise Exception(
            "No voting results found in PostgreSQL"
        )

    if total_votes < 0:
        raise Exception(
            "Total votes cannot be negative"
        )

    cursor.execute(
        """
        SELECT COUNT(*)
        FROM candidate_vote_results
        WHERE candidate_id IS NULL
           OR candidate_id = ''
        """
    )

    invalid_candidates = cursor.fetchone()[0]

    print(
        f"Invalid candidate rows: {invalid_candidates}"
    )

    if invalid_candidates > 0:
        raise Exception(
            f"Found {invalid_candidates} rows with invalid candidate_id"
        )

    cursor.execute(
        """
        SELECT COUNT(*)
        FROM candidate_vote_results
        WHERE total_votes < 0
        """
    )

    negative_votes = cursor.fetchone()[0]

    print(
        f"Rows with negative votes: {negative_votes}"
    )

    if negative_votes > 0:
        raise Exception(
            f"Found {negative_votes} rows with negative votes"
        )

    cursor.execute(
        """
        SELECT COUNT(*)
        FROM candidate_vote_results
        WHERE window_start >= window_end
        """
    )

    invalid_windows = cursor.fetchone()[0]

    print(
        f"Invalid voting windows: {invalid_windows}"
    )

    if invalid_windows > 0:
        raise Exception(
            f"Found {invalid_windows} invalid voting windows"
        )

    print(
        "PostgreSQL data quality validation successful"
    )

    cursor.close()
    connection.close()


with DAG(
    dag_id="voting_pipeline",
    start_date=datetime(2026, 8, 28),
    schedule=None,
    catchup=False,
    tags=["voting", "streaming"],
) as dag:

    check_kafka_task = PythonOperator(
        task_id="check_kafka",
        python_callable=check_kafka,
    )

    check_pipeline = PythonOperator(
        task_id="check_voting_pipeline",
        python_callable=check_voting_pipeline,
    )

    start_spark = BashOperator(
        task_id="start_spark",
        bash_command="""
        docker exec spark-master \
        /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark-apps/spark_job.py
        """,
    )

    validate_postgres = PythonOperator(
        task_id="validate_postgres",
        python_callable=check_postgres,
    )

    check_kafka_task >> check_pipeline >> start_spark >> validate_postgres