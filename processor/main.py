import os
import json
import time
from kafka import KafkaConsumer, KafkaProducer
from sqlalchemy import create_engine, Column, Integer, Float, String, DateTime
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker
from datetime import datetime

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
DATABASE_URL = os.getenv("DATABASE_URL")

Base = declarative_base()

class Metric(Base):
    __tablename__ = "metrics"
    id = Column(Integer, primary_key=True)
    timestamp = Column(DateTime)
    cpu_percent = Column(Float)
    memory_percent = Column(Float)
    disk_percent = Column(Float)

engine = create_engine(DATABASE_URL)
Base.metadata.create_all(engine)
Session = sessionmaker(bind=engine)

consumer = KafkaConsumer(
    'metrics',
    bootstrap_servers=[KAFKA_BROKER],
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

if __name__ == "__main__":
    print("Processor запущен")
    time.sleep(15)
    
    for message in consumer:
        data = message.value
        session = Session()
        
        metric = Metric(
            timestamp=datetime.fromisoformat(data['timestamp']),
            cpu_percent=data['cpu_percent'],
            memory_percent=data['memory_percent'],
            disk_percent=data['disk_percent']
        )
        session.add(metric)
        session.commit()
        
        # Проверка порогов для алертов
        if data['cpu_percent'] > 80 or data['memory_percent'] > 80:
            alert = {
                "type": "warning",
                "message": f"Высокая нагрузка: CPU {data['cpu_percent']}%, RAM {data['memory_percent']}%",
                "timestamp": data['timestamp']
            }
            producer.send('alerts', value=alert)
        
        print(f"Обработаны метрики: {data}")
        session.close()
