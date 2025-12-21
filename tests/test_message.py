from typing import List, Tuple
import pytest
from fastapi.testclient import TestClient
from event_driven_lab.api_producer.main import get_app
import uuid
import json
import io
import avro
from event_driven_lab.helpers import get_channel, get_schema


@pytest.fixture(scope="session")
def client() -> TestClient:
    return TestClient(get_app())


@pytest.fixture(scope="session")
def messages_ids() -> List[str]:
    return [str(uuid.uuid4()) for _ in range(1000)]


# must execute first
def test_message_sent(client: TestClient, messages_ids: List[str]):
    for message in messages_ids:
        body = {"id": message, "message": "this is just a test"}
        res = client.post("test", json=body)
        data = json.loads(res.content)

        assert data["message_id"] == message


# must execute second
def test_message_received(messages_ids: List[str]):
    channel = get_channel()
    schema = get_schema()

    processed_messages_ids = []

    for method_frame, properties, body in channel.consume(
        "tests.messages.system_2",
        inactivity_timeout=1,
        auto_ack=False,
    ):
        bytes_reader = io.BytesIO(body)
        decoder = avro.io.BinaryDecoder(bytes_reader)
        reader = avro.io.DatumReader(schema)
        decoded_message = reader.read(decoder)

        channel.basic_ack(method_frame.delivery_tag)

        current_id = decoded_message["id"]
        assert current_id in messages_ids
        assert current_id == properties.message_id
        assert current_id == properties.headers["correlation_id"]

        processed_messages_ids.append(current_id)

        if messages_ids == processed_messages_ids:
            break

    channel.close()
    assert len(processed_messages_ids) == len(messages_ids)
