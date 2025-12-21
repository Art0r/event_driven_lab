import avro.schema
import avro.io
import io
import pika

schema = avro.schema.parse(
    open("./event_driven_lab/schemas/default_message.json", "rb").read()
)
connection_params = pika.ConnectionParameters(
    host="localhost", port=5672, credentials=pika.PlainCredentials("admin", "password")
)

if __name__ == "__main__":
    connection = pika.BlockingConnection(connection_params)
    channel = connection.channel()

    channel.exchange_declare(
        exchange="event_driven_lab", exchange_type="direct", durable=True
    )

    channel.queue_declare(queue="tests.messages", durable=True)

    channel.queue_bind(exchange="event_driven_lab", queue="tests.messages")

    for method_frame, properties, body in channel.consume("tests.messages"):
        bytes_reader = io.BytesIO(body)
        decoder = avro.io.BinaryDecoder(bytes_reader)
        reader = avro.io.DatumReader(schema)
        decoded_message = reader.read(decoder)
        print(f"Decoded message: {decoded_message}")

        channel.basic_ack(method_frame.delivery_tag)
