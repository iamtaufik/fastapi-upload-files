import asyncio
import aio_pika
import os
import json
import time
from database import SessionLocal, engine
from models import FileMetadata, Base

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")



async def save_to_db(payload):
    data = {
        "file_path": payload["file_path"],
        "event_type": payload["event_type"],
        "timestamp": payload["timestamp"],
        "file_size": payload["file_size"],
        "file_metadata": payload["metadata"],  
    }
    async with SessionLocal() as session:
        file_meta = FileMetadata(**data)
        session.add(file_meta)
        await session.commit()

async def wait_for_rabbitmq(host, port=5672, timeout=30):
    start = time.time()
    while time.time() - start < timeout:
        try:
            print('Retriying')
            reader, writer = await asyncio.open_connection(host, port)
            writer.close()
            await writer.wait_closed()
            return
        except (ConnectionRefusedError, OSError):
            print("🐇 Waiting for RabbitMQ...")
            await asyncio.sleep(2)
    raise TimeoutError("RabbitMQ is not available after waiting.")


async def handle_message(message: aio_pika.IncomingMessage):
    print("📥 Received message!", flush=True)
    async with message.process():
        payload = json.loads(message.body)
        print("📥 Received message:")
        print(json.dumps(payload, indent=2))

        await save_to_db(payload)


async def main():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    await wait_for_rabbitmq(RABBITMQ_HOST)
    connection = await aio_pika.connect_robust(f"amqp://guest:guest@{RABBITMQ_HOST}/")
    channel = await connection.channel()
    queue = await channel.declare_queue("pdf_queue", durable=True)
    await queue.consume(handle_message)
    await queue.consume(handle_message)
    print("✅ Worker listening...")
    await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
