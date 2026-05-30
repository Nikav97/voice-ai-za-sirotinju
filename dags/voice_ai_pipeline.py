from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests, psycopg2, os

GROQ_API_KEY = os.getenv("GROQ_API_KEY")
GROQ_URL = "https://api.groq.com/openai/v1/chat/completions"

def transcribe_audio(**context):
    audio_dir = "/opt/airflow/data"
    files = os.listdir(audio_dir)
    if not files:
        raise FileNotFoundError("No audio files found in /opt/airflow/data")
    # pick the most recently modified file
    files = sorted([os.path.join(audio_dir, f) for f in files], key=os.path.getmtime)
    audio_file = files[-1]

    with open(audio_file, "rb") as f:
        resp = requests.post("http://fastapi:8000/transcribe", files={"file": f})
    resp.raise_for_status()
    transcript = resp.json().get("transcript", "")
    context['ti'].xcom_push(key="transcript", value=transcript)

def groq_summary(**context):
    transcript = context['ti'].xcom_pull(key="transcript")
    headers = {"Authorization": f"Bearer {GROQ_API_KEY}"}
    payload = {
        "model": "llama-3.1-8b-instant",   # ✅ updated model
        "messages": [
            {"role": "system", "content": "You are a meeting assistant."},
            {"role": "user", "content": f"Summarize and extract tasks:\n{transcript}"}
        ]
    }
    resp = requests.post(GROQ_URL, headers=headers, json=payload)
    resp.raise_for_status()
    data = resp.json()
    print("Groq response:", data)  # helpful debug in Airflow logs

    # Robust parsing: handle both "message" and "messages" keys
    choice = data["choices"][0]
    if "message" in choice:
        summary = choice["message"]["content"]
    elif "messages" in choice and choice["messages"]:
        summary = choice["messages"][0]["content"]
    else:
        raise ValueError(f"Unexpected Groq response format: {data}")

    context['ti'].xcom_push(key="summary", value=summary)

def persist_summary(**context):
    transcript = context['ti'].xcom_pull(key="transcript")
    summary = context['ti'].xcom_pull(key="summary")
    conn = psycopg2.connect(
        dbname="voice_ai",
        user="postgres",
        password="secret",
        host="postgres",  # Docker service name
        port=5432
    )
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO summaries (transcript, summary, created_at) VALUES (%s, %s, %s)",
        (transcript, summary, datetime.now())
    )
    conn.commit()
    cur.close()
    conn.close()

with DAG(
    "voice_ai_pipeline",
    start_date=datetime(2026, 5, 30),
    schedule_interval="@daily",
    catchup=False
) as dag:

    t1 = PythonOperator(
        task_id="transcribe_audio",
        python_callable=transcribe_audio,
        provide_context=True
    )

    t2 = PythonOperator(
        task_id="groq_summary",
        python_callable=groq_summary,
        provide_context=True
    )

    t3 = PythonOperator(
        task_id="persist_summary",
        python_callable=persist_summary,
        provide_context=True
    )

    t1 >> t2 >> t3
