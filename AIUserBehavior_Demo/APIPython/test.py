from flask import Flask, request, jsonify
from kafka import KafkaProducer
import joblib
import json
import time
import os

app = Flask(__name__)

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    api_version=(0, 10) 
)

@app.route('/predict', methods=['POST'])
def predict():
    data = request.json

    producer.send("user-behavior", data)
    producer.flush()

    time.sleep(1)

    model_path = "../behavior_model.pkl"
    if not os.path.exists(model_path):
        return jsonify({"error": "Chưa có mô hình nào được huấn luyện!"}), 500

    model = joblib.load(model_path)

    input_data = [
        data['durationSeconds'],
        data['eventType'],
        data['postId'],
        data['scrollVelocity'],
        int(data['stoppedReading']),
        data['timestamp']
    ]

    probas = model.predict_proba([input_data])[0]
    score = probas[1] if len(probas) == 2 else 0 
    print("Data", probas)
    return jsonify({"score": float(score)})

if __name__ == '__main__':
    app.run(port=5001)
