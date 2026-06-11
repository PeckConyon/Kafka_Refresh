import json
import uuid

from confluent_kafka import Producer

producer_config = {
    'bootstrap.servers': 'localhost:9092'

#bootstrap.servers : Provides the initial hosts that act as the starting point for Kafka
                   # client to discover the full set of alive servers in the cluster.
#localhost:9092 : Advertised Listener
}

producer = Producer(producer_config)

def delivery_report(err, msg):
    if err is not None:
        print('Message delivery failed: {}'.format(err))
    else:
        print(f"Message delivered: {msg.value().decode("utf-8") }")
        print(f"Message delivered to -> topic : {msg.topic()} | partition : {msg.partition()} | at offset : {msg.offset()}")

# Prepare an event
order = {
    "order_id": str(uuid.uuid4()),
    "user": "Nimantha",
    "item": "Mushroom Pizza",
    "quantity": 3
}

#convert to kafka compatible type which is byte format

json_str = json.dumps(order).encode("utf-8")

producer.produce(
    topic="orders",
    value=json_str,
    callback= delivery_report
)

producer.flush()  #buffers messages as a batch instead of sending one by one

#track whether message delivered to Kafka or not
