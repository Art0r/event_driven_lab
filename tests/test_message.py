import pytest
from fastapi.testclient import TestClient
from event_driven_lab.api_producer.main import get_app
import uuid
import json


@pytest.fixture
def client() -> TestClient:
    return TestClient(get_app())


def test_send_message_to_consumer(client: TestClient):
    _id = str(uuid.uuid4())
    body = {"id": _id, "message": "this is just a test"}

    res = client.post("test", json=body)

    data = json.loads(res.content)

    assert data["message_id"] == _id
