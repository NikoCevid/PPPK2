from __future__ import annotations

import os
import time
import uuid
from pathlib import Path
from typing import Any, Dict

import requests
from pymongo import MongoClient
import boto3
import json
from io import BytesIO
from datetime import datetime

# ======================
# CONFIG
# ======================

BASE_DIR = Path(__file__).resolve().parent.parent
AUDIO_DIR = BASE_DIR / "audio"

API_URL = "https://aves.regoch.net/api/classify"

LOCATION = {"lat": 46.05, "lon": 16.02}

# MongoDB
MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "birds"
COLLECTION = "audio_classifications"

# MinIO
S3_ENDPOINT = "http://localhost:9000"
S3_ACCESS_KEY = "minioadmin"
S3_SECRET_KEY = "minioadmin"
BUCKET = "bird-audio"

AUDIO_EXTENSIONS = (".wav", ".mp3", ".flac", ".ogg")
TIMEOUT_S = 180.0

# ======================
# CONNECT
# ======================

mongo = MongoClient(MONGO_URI)
db = mongo[DB_NAME]
collection = db[COLLECTION]

s3 = boto3.client(
    "s3",
    endpoint_url=S3_ENDPOINT,
    aws_access_key_id=S3_ACCESS_KEY,
    aws_secret_access_key=S3_SECRET_KEY,
)

# ======================
# HELPERS
# ======================

def classify_file(filepath: Path) -> Dict[str, Any]:
    with open(filepath, "rb") as f:
        files = {
            "file": (filepath.name, f, "application/octet-stream")
        }
        t0 = time.perf_counter()
        resp = requests.post(API_URL, files=files, timeout=TIMEOUT_S)
        duration_ms = int((time.perf_counter() - t0) * 1000)

    try:
        resp.raise_for_status()
        return {
            "status": "ok",
            "duration_ms": duration_ms,
            "response": resp.json(),
        }
    except Exception as e:
        return {
            "status": "error",
            "duration_ms": duration_ms,
            "error": str(e),
            "response": None,
        }


def upload_log(audio_id: str, log_data: dict) -> str:
    key = f"classification_logs/{audio_id}.json"
    body = json.dumps(log_data, indent=2).encode("utf-8")

    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=BytesIO(body),
        ContentType="application/json",
    )
    return key

# ======================
# MAIN PROCESS
# ======================

if not AUDIO_DIR.exists():
    raise RuntimeError(f"Audio directory not found: {AUDIO_DIR}")

for filename in os.listdir(AUDIO_DIR):
    if not filename.lower().endswith(AUDIO_EXTENSIONS):
        continue

    file_path = AUDIO_DIR / filename
    audio_id = str(uuid.uuid4())
    s3_key = f"recordings/{audio_id}_{filename}"

    print(f"🎧 Processing {filename}")

    # Upload audio to MinIO
    s3.upload_file(str(file_path), BUCKET, s3_key)

    # Call real API
    result = classify_file(file_path)

    # Log request/response
    log_key = upload_log(
        audio_id,
        {
            "audio_id": audio_id,
            "filename": filename,
            "api_url": API_URL,
            "result": result,
            "timestamp": datetime.utcnow().isoformat(),
        },
    )

    # Store in MongoDB
    collection.insert_one(
        {
            "audio_id": audio_id,
            "audio": {
                "bucket": BUCKET,
                "object": s3_key,
                "original_filename": filename,
            },
            "location": LOCATION,
            "classification": result.get("response"),
            "status": result["status"],
            "request_log": log_key,
            "classifiedAt": datetime.utcnow().isoformat(),
        }
    )

print("✅ Audio upload + classification finished.")

# ======================
# SNAKEMAKE MARKER
# ======================

LOGS_DIR = BASE_DIR / "logs"
LOGS_DIR.mkdir(exist_ok=True)
(LOGS_DIR / "03_audio.done").write_text("done")
