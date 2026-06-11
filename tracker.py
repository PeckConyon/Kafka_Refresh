import json
import uuid

from confluent_kafka import Consumer

consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'order-tracker', # to let know that there are multiple instances of tracker which are grouped by this group id
    'auto.offset.reset': 'earliest',  # When Consumer connects to kafka and doesn't see which message read  as last one then what to do
}

consumer = Consumer(consumer_config)

consumer.subscribe(["orders"]) #can subscribe to multiple

print('👌 Consumer is running and subscribed to topic orders')

try:
    while True:
        msg = consumer.poll(timeout=1.0)  # poll asks the broker for any new messages on the subscribed topics and returns them to the consumer for processing.
        if msg is None:
            continue
        if msg.error():
            print('Message delivery failed: {}'.format(msg.error()))
            continue

        value = msg.value().decode("utf-8")
        order_dict = json.loads(value)
        order_id = order_dict["order_id"]
        item = order_dict["item"]
        quantity = order_dict["quantity"]
        user = order_dict["user"]
        print("order_id: ", order_id)
        print("item: ", item)
        print("quantity: ", quantity)
        print("user: ", user)

    # Consumers ask / polls the broker if  there are any new messages not the other way round where broker keep pushing to consumers
except KeyboardInterrupt:
    print("Stopping consumer\n")
finally:
    consumer.close()
