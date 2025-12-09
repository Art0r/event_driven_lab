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

    faker = Faker()
    writer = avro.io.DatumWriter(schema)
    bytes_writer = io.BytesIO()
    encoder = avro.io.BinaryEncoder(bytes_writer)
    writer.write(
        {
            "id": str(uuid.uuid4()),
            "message": faker.text(100)
        }, encoder)

    connection = pika.BlockingConnection(connection_params)
    channel = connection.channel()

    channel.exchange_declare(
        exchange='event_driven_lab',
        exchange_type='topic',
        durable=True
    )

    queues = ['system_2_messages', 'system_3_messages']

    for q in queues:
        channel.queue_declare(
            queue=q,
            durable=True
        )

        channel.basic_publish(exchange='event_driven_lab',
                              routing_key=q,
                              body=bytes_writer.getvalue())

    connection.close()
