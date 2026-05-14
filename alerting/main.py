import os
import json
import time
from kafka import KafkaConsumer

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")

consumer = KafkaConsumer(
    'alerts',
    bootstrap_servers=[KAFKA_BROKER],
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

if __name__ == "__main__":
    print("Alerting сервис запущен")
    time.sleep(15)
    
    for message in consumer:
        alert = message.value
        print(f"🚨 АЛЕРТ: {alert['message']} в {alert['timestamp']}")
        # Здесь можно добавить отправку в Telegram, email и т.д.
