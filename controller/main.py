import asyncio
import json
import time
import uuid
import itertools
from urllib.parse import urlparse
import boto3
import httpx
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

S3_ENDPOINT = "http://localhost:9000"
S3_ACCESS_KEY = "minioadmin123"
S3_SECRET_KEY = "minioadmin123"
S3_BUCKET = "configs"
S3_KEY = "app_config.json"

s3 = boto3.client(
    "s3",
    endpoint_url=S3_ENDPOINT,
    aws_access_key_id=S3_ACCESS_KEY,
    aws_secret_access_key=S3_SECRET_KEY
)

state = {
    "desired_replicas": 2,
    "min_replicas": 2,
    "max_replicas": 4,
    "nodes": {},
    "config": {"image": "spp-image:latest", "env": {}},
    "high_load_streak": 0
}

rr_counter = itertools.count()

def fetch_config_from_s3():
    try:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY)
        data = json.loads(obj["Body"].read().decode("utf-8"))
        state["config"] = data
    except Exception as e:
        print(f"[S3 Warning] Using cached config: {e}")

def get_all_active_endpoints():
    endpoints = []
    for node_url, info in state["nodes"].items():
        if info["status"] == "online":
            host = urlparse(node_url).hostname
            for r in info["replicas"]:
                if r.get("port"):
                    endpoints.append(f"http://{host}:{r['port']}")
    return endpoints

async def reconcile_loop():
    async with httpx.AsyncClient(timeout=2.0) as client:
        while True:
            fetch_config_from_s3()
            
            active_nodes = []
            total_running = 0
            
            for node_url, node_info in list(state["nodes"].items()):
                try:
                    resp = await client.get(f"{node_url}/replicas")
                    resp.raise_for_status()
                    replicas = resp.json().get("replicas", [])
                    node_info["status"] = "online"
                    node_info["replicas"] = replicas
                    active_nodes.append(node_url)
                    total_running += len(replicas)
                except Exception:
                    node_info["status"] = "offline"
                    node_info["replicas"] = []

            if active_nodes:
                diff = state["desired_replicas"] - total_running
                
                if diff > 0:
                    for _ in range(diff):
                        target_node = min(active_nodes, key=lambda u: len(state["nodes"][u]["replicas"]))
                        rep_id = str(uuid.uuid4())[:8]
                        payload = {
                            "replica_id": rep_id,
                            "image": state["config"]["image"],
                            "env": state["config"].get("env", {})
                        }
                        try:
                            await client.post(f"{target_node}/replicas", json=payload)
                            state["nodes"][target_node]["replicas"].append({"replica_id": rep_id, "status": "starting"})
                        except Exception as e:
                            print(f"Failed to start on {target_node}: {e}")

                elif diff < 0:
                    for _ in range(abs(diff)):
                        target_node = max(active_nodes, key=lambda u: len(state["nodes"][u]["replicas"]))
                        if state["nodes"][target_node]["replicas"]:
                            rep_to_kill = state["nodes"][target_node]["replicas"].pop()
                            try:
                                await client.delete(f"{target_node}/replicas/{rep_to_kill['replica_id']}")
                            except Exception as e:
                                print(f"Failed to delete on {target_node}: {e}")

            await asyncio.sleep(3)

@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(reconcile_loop())
    yield
    task.cancel()

app = FastAPI(lifespan=lifespan)

class NodeRegister(BaseModel):
    url: str

@app.get("/status")
def get_status():
    all_replicas = []
    for url, info in state["nodes"].items():
        for r in info["replicas"]:
            all_replicas.append({**r, "node": url})
            
    return {
        "desired_replicas": state["desired_replicas"],
        "total_active_replicas": len(all_replicas),
        "nodes": state["nodes"],
        "replicas": all_replicas
    }

@app.post("/scale")
def scale_cluster(replicas: int):
    if replicas < 0:
        raise HTTPException(status_code=400, detail="Replicas must be >= 0")
    state["desired_replicas"] = replicas
    return {"message": f"Desired replicas set to {replicas}"}

@app.post("/nodes")
def add_node(node: NodeRegister):
    url = node.url.rstrip("/")
    if url not in state["nodes"]:
        state["nodes"][url] = {"status": "unknown", "replicas": []}
    return {"message": f"Node {url} registered"}

@app.get("/proxy/{path:path}")
async def proxy_request(path: str):
    """Прокси-балансировщик и триггер автомасштабирования"""
    endpoints = get_all_active_endpoints()
    if not endpoints:
        raise HTTPException(status_code=503, detail="No active replicas available")
        
    target = endpoints[next(rr_counter) % len(endpoints)]
    start = time.time()
    
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.get(f"{target}/{path}")
        
    latency = time.time() - start
    
    if latency > 0.3 and state["desired_replicas"] < state["max_replicas"]:
        state["desired_replicas"] += 1
        
    return {
        "routed_to": target,
        "latency_seconds": round(latency, 3),
        "current_desired_replicas": state["desired_replicas"],
        "response": resp.json()
    }
