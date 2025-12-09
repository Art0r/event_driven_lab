import avro.schema
import avro.io
import io
from faker import Faker
import uuid
import pika

# docker run -d \
#   --name rabbitmq \
#   -p 5672:5672 \
#   -p 15672:15672 \
#   -e RABBITMQ_DEFAULT_USER=admin \
#   -e RABBITMQ_DEFAULT_PASS=password \
#   rabbitmq:management

schema = avro.schema.parse(
    open("./event_driven_lab/schemas/default_message.json", "rb").read()
)
connection_params = pika.ConnectionParameters(
    host='localhost',
    port=5672,
    credentials=pika.PlainCredentials('admin', 'password')
)

if __name__ == "__main__":

    connection = pika.BlockingConnection(connection_params)
    channel = connection.channel()

    channel.exchange_declare(
        exchange='event_driven_lab',
        exchange_type='topic',
        durable=True
    )

    channel.queue_declare(
        queue='system_3_messages',
        durable=True
    )

    channel.queue_bind(
        exchange='event_driven_lab',
        queue='system_3_messages',
        routing_key='system_3_messages'
    )

    for method_frame, properties, body in channel.consume('system_3_messages'):
        bytes_reader = io.BytesIO(body)
        decoder = avro.io.BinaryDecoder(bytes_reader)
        reader = avro.io.DatumReader(schema)
        decoded_message = reader.read(decoder)
        print(f"Decoded message: {decoded_message}")

        channel.basic_ack(method_frame.delivery_tag)
