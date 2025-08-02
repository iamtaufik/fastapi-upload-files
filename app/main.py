from fastapi import FastAPI, UploadFile, File
from minio import Minio
import aio_pika
import os
import json
from datetime import datetime
from io import BytesIO

app = FastAPI()

# Config
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

BUCKET_NAME = "pdf-files"

MINIO_HOST = os.getenv("MINIO_HOST", "minio")
MINIO_PORT = int(os.getenv("MINIO_PORT", "9000"))

minio_client = Minio(
    f"{MINIO_HOST}:{MINIO_PORT}",
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False,
)

if not minio_client.bucket_exists(BUCKET_NAME):
    minio_client.make_bucket(BUCKET_NAME)


@app.post("/upload")
async def upload_file(file: UploadFile = File(...)):
    contents = await file.read()
    file_size = len(contents)
    file_path = f"{BUCKET_NAME}/{file.filename}"

    minio_client.put_object(
        BUCKET_NAME,
        file.filename,
        data=BytesIO(contents),
        length=file_size,
        content_type="application/pdf",
    )

    message = {
        "file_path": file_path,
        "event_type": "file_uploaded",
        "timestamp": datetime.utcnow().isoformat(),
        "file_size": file_size,
        "metadata": {
            "filename": file.filename,
            "content_type": file.content_type,
        },
    }

    connection = await aio_pika.connect_robust(f"amqp://guest:guest@{RABBITMQ_HOST}/")
    channel = await connection.channel()
    await channel.declare_queue("pdf_queue", durable=True)
    await channel.default_exchange.publish(
        aio_pika.Message(body=json.dumps(message).encode()),
        routing_key="pdf_queue",
    )
    print("📤 Published message to pdf_queue")
    await connection.close()

    return {"message": "File uploaded & event sent", "data": message}
