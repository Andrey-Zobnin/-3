import os
from fastapi import FastAPI
from sqlalchemy import create_engine, Column, Integer, Float, DateTime
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker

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
Session = sessionmaker(bind=engine)

app = FastAPI(title="Monitoring API")

@app.get("/")
def root():
    return {"status": "ok", "service": "monitoring-api"}

@app.get("/metrics/latest")
def get_latest_metrics(limit: int = 10):
    session = Session()
    metrics = session.query(Metric).order_by(Metric.timestamp.desc()).limit(limit).all()
    result = [
        {
            "id": m.id,
            "timestamp": m.timestamp.isoformat(),
            "cpu_percent": m.cpu_percent,
            "memory_percent": m.memory_percent,
            "disk_percent": m.disk_percent
        }
        for m in metrics
    ]
    session.close()
    return result

@app.get("/metrics/stats")
def get_stats():
    session = Session()
    from sqlalchemy import func
    
    stats = session.query(
        func.avg(Metric.cpu_percent).label('avg_cpu'),
        func.max(Metric.cpu_percent).label('max_cpu'),
        func.avg(Metric.memory_percent).label('avg_memory'),
        func.max(Metric.memory_percent).label('max_memory')
    ).first()
    
    session.close()
    return {
        "avg_cpu": round(stats.avg_cpu, 2) if stats.avg_cpu else 0,
        "max_cpu": round(stats.max_cpu, 2) if stats.max_cpu else 0,
        "avg_memory": round(stats.avg_memory, 2) if stats.avg_memory else 0,
        "max_memory": round(stats.max_memory, 2) if stats.max_memory else 0
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
