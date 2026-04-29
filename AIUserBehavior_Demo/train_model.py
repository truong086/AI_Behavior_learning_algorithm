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

data_path = 'user_behavior.csv'
required_keys = ["userId", "categoryId", "timeOnPage", "scrolledToBottom", "liked", "timeOfDay", "device"]

print("Listening to Kafka topic 'user-behavior'...")

for message in consumer:
    try:
        data = message.value
        print("Message received:", data)

        if not all(k in data for k in required_keys):
            print("Thiếu trường trong message: ", data)
            continue

        label = 1 if data.get("liked", False) or data.get("scrolledToBottom", False) else 0

        row = {
            "UserId": data["userId"],
            "CategoryId": data["categoryId"],
            "TimeOnPage": data["timeOnPage"],
            "ScrolledToBottom": int(data["scrolledToBottom"]),
            "Liked": int(data["liked"]),
            "TimeOfDay": data["timeOfDay"],
            "Device": data["device"],
            "Label": label
        }

        df_new = pd.DataFrame([row])
        header_needed = not os.path.exists(data_path)
        with open(data_path, mode='a', newline='', encoding='utf-8') as f:
             df_new.to_csv(f, header=header_needed, index=False)


        df = pd.read_csv(data_path)

        df['ScrolledToBottom'] = df['ScrolledToBottom'].astype(str).str.lower().map({'true': 1, 'false': 0, '1': 1, '0': 0})
        df['Liked'] = df['Liked'].astype(str).str.lower().map({'true': 1, 'false': 0, '1': 1, '0': 0})

        df['Device'] = LabelEncoder().fit_transform(df['Device'])

        X = df[['UserId', 'CategoryId', 'TimeOnPage', 'ScrolledToBottom', 'Liked', 'TimeOfDay', 'Device']]
        y = df['Label']

        model = RandomForestClassifier()
        model.fit(X, y)

        joblib.dump(model, "behavior_model.pkl")
        print("Model trained and saved.")

    except Exception as e:
        print("Lỗi xử lý message:", e)
