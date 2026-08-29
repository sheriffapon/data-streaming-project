
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

print("Comment producer started.")
print("Type a comment and press Enter.")
print("Type 'exit' to stop.")

while True:
    comment = input("Comment: ")

    if comment.lower() == "exit":
        break

    data = {
        "comment": comment
    }

    producer.send(
        "comments",
        value=data
    )

    producer.flush()

    print(f"Comment sent: {comment}")

producer.close()
