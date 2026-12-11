import os
import time
import math
from fastapi import FastAPI

app = FastAPI()
START_TIME = time.time()
REPLICA_ID = os.getenv("REPLICA_ID", "unknown")

@app.get("/health")
def health():
    return {
        "replica_id": REPLICA_ID,
        "status": "running",
        "uptime_seconds": round(time.time() - START_TIME, 2)
    }

@app.get("/work")
def do_work():
    # Имитация нагрузки на CPU
    end = time.time() + 0.5
    while time.time() < end:
        math.sqrt(12345.6789)
    return {"status": "done", "replica_id": REPLICA_ID}
