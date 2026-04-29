# send_test.py
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

sample = {
    "userId": 101,
    "categoryId": 5,
    "timeOnPage": 20.5,
    "scrolledToBottom": True,
    "liked": False,
    "timeOfDay": 10,
    "device": "Mobile"
}

producer.send("user-behavior", sample)
producer.flush()
print("✅ Sent test message to Kafka")
