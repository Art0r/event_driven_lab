from typing import Annotated
import avro.schema
import avro.io
import io
from faker import Faker
import uuid
import pika
from fastapi import Depends, FastAPI
import uvicorn
from pydantic import BaseModel, Field
import time
from event_driven_lab.helpers import get_channel, get_schema


class Message(BaseModel):
    id: str = Field(default=..., max_length=100)
    message: str = Field(default=..., max_length=100)


def get_app() -> FastAPI:
    app = FastAPI()

    @app.post("/test")
    async def test(
        data: Message,
        channel: Annotated[pika.channel.Channel, Depends(get_channel)],
        schema: Annotated[avro.schema.Schema, Depends(get_schema)],
    ):
        writer = avro.io.DatumWriter(schema)
        bytes_writer = io.BytesIO()
        encoder = avro.io.BinaryEncoder(bytes_writer)
        writer.write(data.model_dump(), encoder)

        channel.basic_publish(
            exchange="event_driven_lab",
            routing_key="tests.messages.system_2",
            body=bytes_writer.getvalue(),
            properties=pika.BasicProperties(
                message_id=data.id,
                timestamp=int(time.time()),
                content_type="application/avro",
                headers={
                    "event_type": "user_created",
                    "source": "auth_service",
                    "version": "1.0",
                    "correlation_id": data.id,
                },
            ),
        )

        channel.close()

        return {"message_id": data.id}

    return app


if __name__ == "__main__":
    uvicorn.run(
        "event_driven_lab.api_producer.main:get_app",
        host="0.0.0.0",
        port=8000,
        reload=True,
    )
