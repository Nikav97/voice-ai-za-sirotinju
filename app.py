
from fastapi import FastAPI, UploadFile
import tempfile
import os
import whisper
from pydub import AudioSegment

app = FastAPI()

# Load Whisper model once at startup
model = whisper.load_model("base")  # options: "tiny", "small", "medium", "large"

@app.get("/")
def root():
    return {"message": "FastAPI with Whisper is running"}

@app.post("/transcribe")
async def transcribe(file: UploadFile):
    # Save uploaded file temporarily
    suffix = os.path.splitext(file.filename)[1].lower()
    with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
        tmp.write(await file.read())
        tmp_path = tmp.name

    # Convert to WAV if not already
    if suffix != ".wav":
        sound = AudioSegment.from_file(tmp_path)
        wav_path = tmp_path.rsplit(".", 1)[0] + ".wav"
        sound.export(wav_path, format="wav")
    else:
        wav_path = tmp_path

    # Transcribe with Whisper
    result = model.transcribe(wav_path)
    transcript = result["text"]

    return {"transcript": transcript}
