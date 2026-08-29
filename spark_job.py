
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    sum,
    to_timestamp,
    window,
    struct,
    to_json
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)
import psycopg2


POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.getenv("POSTGRES_DB", "voting")
POSTGRES_USER = os.getenv("POSTGRES_USER", "voting")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")


def write_to_postgres(batch_df, batch_id):

    print(f"Writing batch {batch_id} to PostgreSQL")

    if batch_df.isEmpty():
        print("Batch is empty")
        return

    rows = (
        batch_df
        .select(
            col("candidate_id"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("total_votes")
        )
        .collect()
    )

    connection = psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        database=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD
    )

    cursor = connection.cursor()

    for row in rows:

        cursor.execute(
            """
            INSERT INTO candidate_vote_results
            (
                candidate_id,
                window_start,
                window_end,
                total_votes
            )
            VALUES (%s, %s, %s, %s)

            ON CONFLICT
            (
                candidate_id,
                window_start,
                window_end
            )

            DO UPDATE SET
                total_votes = EXCLUDED.total_votes
            """,
            (
                row["candidate_id"],
                row["window_start"],
                row["window_end"],
                row["total_votes"]
            )
        )

    connection.commit()

    cursor.close()
    connection.close()

    print(f"Batch {batch_id} written to PostgreSQL")


def main():

    spark = (
        SparkSession.builder
        .appName("VotingAnalytics")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    vote_schema = StructType([
        StructField(
            "voter_id",
            StringType(),
            True
        ),
        StructField(
            "candidate_id",
            StringType(),
            True
        ),
        StructField(
            "voting_time",
            StringType(),
            True
        ),
        StructField(
            "vote",
            IntegerType(),
            True
        )
    ])

    votes = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            "kafka:29092"
        )
        .option(
            "subscribe",
            "votes"
        )
        .option(
            "startingOffsets",
            "earliest"
        )
        .load()
    )

    vote_df = (
        votes
        .select(
            from_json(
                col("value").cast("string"),
                vote_schema
            ).alias("vote")
        )
        .select(
            "vote.voter_id",
            "vote.candidate_id",
            "vote.voting_time",
            "vote.vote"
        )
    )

    vote_df = vote_df.withColumn(
        "voting_time",
        to_timestamp(col("voting_time"))
    )

    vote_df = vote_df.withWatermark(
        "voting_time",
        "1 minute"
    )

    votes_per_candidate = (
        vote_df
        .groupBy(
            window(
                col("voting_time"),
                "5 minutes"
            ),
            col("candidate_id")
        )
        .agg(
            sum("vote").alias("total_votes")
        )
    )

    postgres_query = (
        votes_per_candidate
        .writeStream
        .outputMode("update")
        .foreachBatch(write_to_postgres)
        .option(
            "checkpointLocation",
            "/tmp/voting-postgres-checkpoint"
        )
        .start()
    )

    kafka_output = (
        votes_per_candidate
        .select(
            col("candidate_id").cast("string").alias("key"),
            to_json(
                struct(
                    col("candidate_id"),
                    col("window.start").alias("window_start"),
                    col("window.end").alias("window_end"),
                    col("total_votes")
                )
            ).alias("value")
        )
    )

    kafka_query = (
        kafka_output
        .writeStream
        .format("kafka")
        .outputMode("update")
        .option(
            "kafka.bootstrap.servers",
            "kafka:29092"
        )
        .option(
            "topic",
            "aggregated-votes"
        )
        .option(
            "checkpointLocation",
            "/tmp/voting-kafka-checkpoint"
        )
        .start()
    )

    postgres_query.awaitTermination()
    kafka_query.awaitTermination()

    spark.stop()


if __name__ == "__main__":
    main()
