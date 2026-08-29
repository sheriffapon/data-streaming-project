import json
import psycopg2

from confluent_kafka import Consumer


consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "votes-consumer-group",
    "auto.offset.reset": "earliest"
})

consumer.subscribe(["votes"])

conn = psycopg2.connect(
    host="localhost",
    dbname="voting",
    user="voting",
    password=os.getenv("POSTGRES_PASSWORD")
)

cur = conn.cursor()

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            continue

        vote = json.loads(
            msg.value().decode("utf-8")
        )

        cur.execute("""
            INSERT INTO votes (
                voter_id,
                candidate_id,
                voting_time,
                vote
            )
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (
                voter_id,
                candidate_id
            ) DO NOTHING
        """, (
            vote["voter_id"],
            vote["candidate_id"],
            vote["voting_time"],
            vote["vote"]
        ))

        conn.commit()

except KeyboardInterrupt:
    pass

finally:
    consumer.close()
    cur.close()
    conn.close()