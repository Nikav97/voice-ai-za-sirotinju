import streamlit as st
import psycopg2

def get_summaries():
    conn = psycopg2.connect(
        dbname="voice_ai",
        user="postgres",
        password="secret",
        host="postgres",
        port=5432
    )
    cur = conn.cursor()
    cur.execute("SELECT transcript, summary, created_at FROM summaries ORDER BY created_at DESC")
    rows = cur.fetchall()
    conn.close()
    return rows

st.title("🎙️ Meeting Summaries")

for transcript, summary, created_at in get_summaries():
    st.subheader(f"Meeting on {created_at}")
    with st.expander("Transcript"):
        st.write(transcript)
    st.write("**Summary:**")
    st.write(summary)
