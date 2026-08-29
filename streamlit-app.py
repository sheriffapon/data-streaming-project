
import streamlit as st
import pandas as pd
from sqlalchemy import create_engine
from kafka import KafkaConsumer
import json

POSTGRES_DB = os.getenv("POSTGRES_DB", "voting")
POSTGRES_USER = os.getenv("POSTGRES_USER", "voting")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")

st.set_page_config(
    page_title="Live Voting Dashboard",
    page_icon="🗳️",
    layout="wide"
)

st.title("🗳️ Real-Time Voting Dashboard")
st.write("Live election results")

DATABASE_URL = (
    f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

engine = create_engine(DATABASE_URL)


@st.cache_resource
def create_kafka_consumer():
    return KafkaConsumer(
        "comments",
        bootstrap_servers="localhost:9092",
        value_deserializer=lambda value: json.loads(
            value.decode("utf-8")
        ),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="streamlit-comments"
    )


consumer = create_kafka_consumer()


def get_votes():
    query = """
        SELECT candidate_id, window_start, window_end, total_votes
        FROM candidate_vote_results
        ORDER BY window_start DESC
    """

    return pd.read_sql(query, engine)


df = get_votes()

if df.empty:

    st.info("No voting results available yet.")

else:

    results = (
        df.groupby("candidate_id")["total_votes"]
        .sum()
        .reset_index()
        .sort_values(
            "total_votes",
            ascending=False
        )
    )

    total_votes = int(
        results["total_votes"].sum()
    )

    winner = results.iloc[0]["candidate_id"]

    winner_votes = int(
        results.iloc[0]["total_votes"]
    )

    results["percentage"] = (
        results["total_votes"]
        / total_votes
        * 100
    ).round(2)

    col1, col2, col3 = st.columns(3)

    with col1:
        st.metric(
            "Candidates",
            len(results)
        )

    with col2:
        st.metric(
            "Total Votes",
            total_votes
        )

    with col3:
        st.metric(
            "Current Leader",
            winner
        )

    st.subheader("🏆 Current Leader")

    st.success(
        f"{winner} is leading with "
        f"{winner_votes} votes "
        f"({results.iloc[0]['percentage']}%)"
    )

    st.subheader("📊 Vote Distribution")

    st.bar_chart(
        results.set_index(
            "candidate_id"
        )["total_votes"]
    )

    st.subheader("🏅 Leaderboard")

    leaderboard = results.copy()

    leaderboard.insert(
        0,
        "Rank",
        range(1, len(leaderboard) + 1)
    )

    leaderboard["total_votes"] = (
        leaderboard["total_votes"]
        .astype(int)
    )

    leaderboard = leaderboard[
        [
            "Rank",
            "candidate_id",
            "total_votes",
            "percentage"
        ]
    ]

    leaderboard.columns = [
        "Rank",
        "Candidate",
        "Votes",
        "Percentage"
    ]

    st.dataframe(
        leaderboard,
        width="stretch",
        hide_index=True
    )

st.subheader("💬 Live Comments")

records = consumer.poll(
    timeout_ms=1000,
    max_records=20
)

comments = []

for messages in records.values():

    for message in messages:

        comment = message.value.get("comment")

        if comment:
            comments.append(comment)

if comments:

    for comment in comments:
        st.info(comment)

else:

    st.write("Waiting for new comments...")

st.subheader("📋 Voting Windows")

st.dataframe(
    df,
    width="stretch",
    hide_index=True
)
