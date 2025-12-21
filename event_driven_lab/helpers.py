import pika
import avro


def _get_connection_params() -> pika.ConnectionParameters:
    return pika.ConnectionParameters(
        host="localhost",
        port=5672,
        credentials=pika.PlainCredentials("admin", "password"),
    )


def get_channel() -> pika.channel.Channel:
    connection = pika.BlockingConnection(_get_connection_params())
    channel = connection.channel()

    channel.exchange_declare(
        exchange="event_driven_lab", exchange_type="topic", durable=True
    )

    channel.queue_declare(queue="tests.messages.system_2", durable=True)

    channel.queue_bind(exchange="event_driven_lab",
                       queue="tests.messages.system_2")

    return channel


def get_schema() -> avro.schema.Schema:
    return avro.schema.parse(
        open("./event_driven_lab/schemas/default_message.json", "rb").read()
    )
