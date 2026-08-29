import psycopg2
import requests
import json

from confluent_kafka import Producer


BASE_URL = "https://randomuser.me/api/?nat=gb"

PARTIES = [
    "Management_Party",
    "Savior Party",
    "Tech Republic Party"
]

KAFKA_TOPIC = "voter_data"
TOTAL_VOTERS = 1000
BATCH_SIZE = 100


producer = Producer({
    "bootstrap.servers": "localhost:9092"
})


def delivery_report(err, msg):
    if err is not None:

        print(f"Message delivery failed: {err}")

    else:

        print(
            f"Producer voter {msg.key().decode('utf-8')} "
            f"data: {msg.value().decode('utf-8')}"
        )


def create_tables(conn, cur):

    cur.execute("""
        CREATE TABLE IF NOT EXISTS candidates (
            candidate_id VARCHAR(255) PRIMARY KEY,
            candidate_name VARCHAR(255),
            party_affilation VARCHAR(255),
            biography TEXT,
            campaign_platform TEXT,
            photo_url TEXT
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS voters (
            voter_id VARCHAR(255) PRIMARY KEY,
            voter_name VARCHAR(255),
            date_of_birth DATE,
            gender VARCHAR(255),
            nationality VARCHAR(255),
            registration_number VARCHAR(255),
            address_street VARCHAR(255),
            address_state VARCHAR(255),
            address_country VARCHAR(255),
            address_postcode VARCHAR(255),
            email VARCHAR(255),
            phone_number VARCHAR(255),
            picture TEXT,
            registered_age INTEGER
        )
    """)

    cur.execute("""
        CREATE TABLE IF NOT EXISTS votes (
            voter_id VARCHAR(255),
            candidate_id VARCHAR(255),
            voting_time TIMESTAMP,
            vote INT DEFAULT 1,
            PRIMARY KEY (voter_id, candidate_id)
        )
    """)

    conn.commit()


def generate_candidate_data(candidate_number, total_parties):

    response = requests.get(
        BASE_URL + "&gender=" +
        ("female" if candidate_number % 2 == 1 else "male"),
        timeout=(5, 10)
    )

    response.raise_for_status()

    if response.status_code == 200:

        user_data = response.json()["results"][0]

        return {
            "candidate_id": user_data["login"]["uuid"],
            "candidate_name": (
                f"{user_data['name']['first']} "
                f"{user_data['name']['last']}"
            ),
            "party_affilation": (
                PARTIES[candidate_number % total_parties]
            ),
            "biography": "A brief biography of the candidate",
            "campaign_platform": (
                "Key campaign promises and platform"
            ),
            "photo_url": user_data["picture"]["large"]
        }

    return None


def generate_voter_data(batch_size):

    response = requests.get(
        BASE_URL + f"&results={batch_size}",
        timeout=(5, 30)
    )

    response.raise_for_status()

    if response.status_code == 200:

        users = response.json()["results"]

        voters = []

        for user_data in users:

            voter = {

                "voter_id": user_data["login"]["uuid"],

                "voter_name": (
                    f"{user_data['name']['first']} "
                    f"{user_data['name']['last']}"
                ),

                "date_of_birth": (
                    user_data["dob"]["date"][:10]
                ),

                "gender": user_data["gender"],

                "nationality": user_data["nat"],

                "registration_number": (
                    user_data["login"]["username"]
                ),

                "address_street": (
                    f"{user_data['location']['street']['number']} "
                    f"{user_data['location']['street']['name']}"
                ),

                "address_state": (
                    user_data["location"]["state"]
                ),

                "address_country": (
                    user_data["location"]["country"]
                ),

                "address_postcode": (
                    str(user_data["location"]["postcode"])
                ),

                "email": user_data["email"],

                "phone_number": user_data["phone"],

                "picture": user_data["picture"]["large"],

                "registered_age": (
                    user_data["registered"]["age"]
                )
            }

            voters.append(voter)

        return voters

    return []


def insert_voter(cur, voter):

    cur.execute("""
        INSERT INTO voters (
            voter_id,
            voter_name,
            date_of_birth,
            gender,
            nationality,
            registration_number,
            address_street,
            address_state,
            address_country,
            address_postcode,
            email,
            phone_number,
            picture,
            registered_age
        )
        VALUES (
            %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s
        )
    """, (

        voter["voter_id"],
        voter["voter_name"],
        voter["date_of_birth"],
        voter["gender"],
        voter["nationality"],
        voter["registration_number"],
        voter["address_street"],
        voter["address_state"],
        voter["address_country"],
        voter["address_postcode"],
        voter["email"],
        voter["phone_number"],
        voter["picture"],
        voter["registered_age"]

    ))


def send_voter_to_kafka(voter):

    producer.produce(

        KAFKA_TOPIC,

        key=voter["voter_id"],

        value=json.dumps(voter).encode("utf-8"),

        callback=delivery_report

    )

    producer.poll(0)


if __name__ == "__main__":

    try:

        conn = psycopg2.connect(
            host="localhost",
            dbname="voting",
            user="voting",
            password=os.getenv("POSTGRES_PASSWORD")
        )

        cur = conn.cursor()

        create_tables(conn, cur)

        cur.execute("SELECT * FROM candidates")

        candidates = cur.fetchall()

        if len(candidates) == 0:

            for i in range(3):

                candidate = generate_candidate_data(i, 3)

                if candidate:

                    cur.execute("""
                        INSERT INTO candidates (
                            candidate_id,
                            candidate_name,
                            party_affilation,
                            biography,
                            campaign_platform,
                            photo_url
                        )
                        VALUES (%s, %s, %s, %s, %s, %s)
                    """, (

                        candidate["candidate_id"],
                        candidate["candidate_name"],
                        candidate["party_affilation"],
                        candidate["biography"],
                        candidate["campaign_platform"],
                        candidate["photo_url"]

                    ))

            conn.commit()

        cur.execute("SELECT COUNT(*) FROM voters")

        voter_count = cur.fetchone()[0]

        if voter_count == 0:

            voters_sent = 0

            while voters_sent < TOTAL_VOTERS:

                remaining = TOTAL_VOTERS - voters_sent

                current_batch_size = min(
                    BATCH_SIZE,
                    remaining
                )

                voters = generate_voter_data(
                    current_batch_size
                )

                for voter in voters:

                    insert_voter(cur, voter)

                    send_voter_to_kafka(voter)

                    voters_sent += 1

            conn.commit()

        producer.flush()

        cur.close()

        conn.close()

    except Exception as e:

        producer.flush()

        raise