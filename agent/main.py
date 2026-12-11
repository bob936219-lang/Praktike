from datetime import datetime, timezone
import docker
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI()
client = docker.from_env()
LABEL_PREFIX = "mini_orch_replica"

class StartReplicaRequest(BaseModel):
    replica_id: str
    image: str
    env: dict = {}

@app.get("/replicas")
def get_replicas():
    containers = client.containers.list(filters={"label": LABEL_PREFIX})
    result = []
    now = datetime.now(timezone.utc)
    
    for c in containers:
        c.reload()
        started_str = c.attrs["State"]["StartedAt"]
        clean_ts = started_str[:19]
        started_dt = datetime.strptime(clean_ts, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        uptime = round((now - started_dt).total_seconds(), 2)
        
        ports = c.attrs.get("NetworkSettings", {}).get("Ports", {})
        host_port = None
        if ports and "8080/tcp" in ports and ports["8080/tcp"]:
            host_port = ports["8080/tcp"][0]["HostPort"]
            
        result.append({
            "replica_id": c.labels.get(LABEL_PREFIX),
            "container_id": c.short_id,
            "status": c.status,
            "uptime_seconds": max(0, uptime),
            "port": host_port
        })
    return {"replicas": result}

@app.post("/replicas")
def create_replica(req: StartReplicaRequest):
    try:
        env_vars = req.env.copy()
        env_vars["REPLICA_ID"] = req.replica_id
        
        container = client.containers.run(
            req.image,
            detach=True,
            name=f"spp_{req.replica_id}",
            labels={LABEL_PREFIX: req.replica_id},
            environment=env_vars,
            ports={"8080/tcp": None}
        )
        return {"status": "started", "replica_id": req.replica_id, "container_id": container.short_id}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@app.delete("/replicas/{replica_id}")
def delete_replica(replica_id: str):
    containers = client.containers.list(all=True, filters={"label": f"{LABEL_PREFIX}={replica_id}"})
    if not containers:
        raise HTTPException(status_code=404, detail="Replica not found")
    for c in containers:
        c.remove(force=True)
    return {"status": "deleted", "replica_id": replica_id}
