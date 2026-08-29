import psycopg2
import json
import random
from datetime import datetime

from confluent_kafka import Producer

KAFKA_TOPIC = "votes"
TOTAL_VOTES = 1000

producer = Producer({
    "bootstrap.servers": "localhost:9092"
})


def create_vote_data(voter, candidate):
    return {
        "voter_id": voter[0],
        "candidate_id": candidate[0],
        "voting_time": datetime.now().isoformat(),
        "vote": 1
    }


def send_vote_to_kafka(vote):
    producer.produce(
        KAFKA_TOPIC,
        key=vote["voter_id"],
        value=json.dumps(vote).encode("utf-8")
    )
    producer.poll(0)


if __name__ == "__main__":
    try:
        conn = psycopg2.connect(
            host="localhost",
            dbname=os.getenv("POSTGRES_DB", "voting"),
            user=os.getenv("POSTGRES_USER", "voting"),
            password=os.getenv("POSTGRES_PASSWORD"),
            host=os.getenv("POSTGRES_HOST", "localhost"),
            port=os.getenv("POSTGRES_PORT", "5432")
        )

        cur = conn.cursor()

        cur.execute("""
            SELECT voter_id
            FROM voters
        """)
        voters = cur.fetchall()

        cur.execute("""
            SELECT candidate_id
            FROM candidates
        """)
        candidates = cur.fetchall()

        if len(voters) == 0:
            raise Exception("No voters found in PostgreSQL")

        if len(candidates) == 0:
            raise Exception("No candidates found in PostgreSQL")

        total_votes = min(TOTAL_VOTES, len(voters))

        selected_voters = random.sample(voters, total_votes)

        for voter in selected_voters:
            candidate = random.choice(candidates)

            vote = create_vote_data(voter, candidate)

            send_vote_to_kafka(vote)

        producer.flush()

        cur.close()
        conn.close()

    except Exception:
        producer.flush()
        raise