from kafka import KafkaConsumer
import pandas as pd
import joblib
import json
from sklearn.ensemble import RandomForestClassifier
from sklearn.preprocessing import LabelEncoder
import os

consumer = KafkaConsumer(
    'user-behavior',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='latest',
    group_id='ai-train-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

data_path = 'test.csv'
required_keys = ["durationSeconds", "eventType", "postId", "scrollVelocity", "stoppedReading", "timestamp"]

print("Listening to Kafka topic 'user-behavior'...")

for message in consumer:
    try:
        data = message.value
        print("Message received:", data)

        if not all(k in data for k in required_keys):
            print("Thiếu trường trong message. Bỏ qua:", data)
            continue

        label = 1 if data.get("stoppedReading", False) else 0
        row = {
            "timestamp": data["timestamp"],
            "eventType": data["eventType"],
            "postId": data["postId"],
            "scrollVelocity": int(data["scrollVelocity"]),
            "stoppedReading": int(data["stoppedReading"]),
            "Label": label
        }

        df_new = pd.DataFrame([row])
        header_needed = not os.path.exists(data_path)
        with open(data_path, mode='a', newline='', encoding='utf-8') as f:
             df_new.to_csv(f, header=header_needed, index=False)


        df = pd.read_csv(data_path)

        df['stoppedReading'] = df['stoppedReading'].astype(str).str.lower().map({'true': 1, 'false': 0, '1': 1, '0': 0})

        X = df[['timestamp', 'eventType', 'postId', 'scrollVelocity', 'stoppedReading']]
        y = df['Label']

        model = RandomForestClassifier()
        model.fit(X, y)

        joblib.dump(model, "behavior_model.pkl")
        print("Model trained and saved.")

    except Exception as e:
        print("Lỗi xử lý message:", e)
