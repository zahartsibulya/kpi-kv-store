import hashlib
import bisect
import random
import asyncio
from typing import Any, Optional
import httpx
from fastapi import FastAPI, HTTPException, Response
from pydantic import BaseModel

app = FastAPI(title="Distributed KV Store Coordinator (Milestone 3)", version="3.0.0")


class ConsistentHashRing:
    def __init__(self, virtual_nodes: int = 100):
        self.virtual_nodes = virtual_nodes
        self.ring: dict[int, str] = {}
        self.sorted_keys: list[int] = []
        self.active_shards: set[str] = set()

    def _hash(self, key: str) -> int:
        return int(hashlib.md5(key.encode("utf-8")).hexdigest(), 16)

    def add_shard(self, shard_id: str):
        if shard_id in self.active_shards:
            return
        self.active_shards.add(shard_id)
        for i in range(self.virtual_nodes):
            vnode_key = f"{shard_id}#vnode-{i}"
            h = self._hash(vnode_key)
            self.ring[h] = shard_id
            bisect.insort(self.sorted_keys, h)

    def get_shard(self, partition_key: str) -> str:
        if not self.sorted_keys:
            raise HTTPException(status_code=503, detail="No shards registered in cluster")
        h = self._hash(partition_key)
        idx = bisect.bisect(self.sorted_keys, h)
        if idx == len(self.sorted_keys):
            idx = 0
        return self.ring[self.sorted_keys[idx]]


hash_ring = ConsistentHashRing(virtual_nodes=100)
# {shard_id: {node_id: {"node_id": str, "role": str, "url": str}}}
shard_replicas: dict[str, dict[str, dict[str, str]]] = {}
tables: dict[str, dict] = {}
quorum_config = {"N": 3, "W": 2, "R": 2}


class ReplicaRegistration(BaseModel):
    shard_id: str
    node_id: str
    role: str
    url: str


class QuorumUpdate(BaseModel):
    W: int
    R: int


class TableDefinition(BaseModel):
    table_name: str
    partition_key: str
    sort_key: Optional[str] = None
    attributes: Optional[dict[str, str]] = None


class ItemCreate(BaseModel):
    partition_key: str
    sort_key: Optional[str] = None
    value: Any


@app.post("/shards/register")
def register_replica(data: ReplicaRegistration):
    hash_ring.add_shard(data.shard_id)
    replicas = shard_replicas.setdefault(data.shard_id, {})
    replicas[data.node_id] = data.model_dump()
    print(f"[Coordinator] Репліка {data.node_id} ({data.role}) додана до {data.shard_id}")
    return {"status": "registered", "shard_id": data.shard_id, "replicas": list(replicas.keys())}


@app.get("/shards")
def list_shards():
    return {
        "quorum": quorum_config,
        "virtual_nodes_per_shard": hash_ring.virtual_nodes,
        "shards": shard_replicas,
    }


@app.get("/shards/status")
async def cluster_wal_status():
    """Показує applied_seq та wal_offset усіх 6 реплік для демонстрації на захисті."""
    statuses = {}
    async with httpx.AsyncClient() as client:
        for shard_id, nodes in shard_replicas.items():
            statuses[shard_id] = {}
            for node_id, info in nodes.items():
                try:
                    resp = await client.get(f"{info['url']}/internal/status", timeout=1.5)
                    statuses[shard_id][node_id] = resp.json()
                except Exception:
                    statuses[shard_id][node_id] = {"status": "OFFLINE"}
    return statuses


@app.post("/quorum")
def update_quorum(cfg: QuorumUpdate):
    quorum_config["W"] = cfg.W
    quorum_config["R"] = cfg.R
    return {"quorum": quorum_config, "consistent": (cfg.R + cfg.W) > quorum_config["N"]}


@app.post("/tables", status_code=201)
def register_table(table: TableDefinition):
    if table.table_name in tables:
        raise HTTPException(status_code=409, detail="Table already exists")
    tables[table.table_name] = table.model_dump()
    return tables[table.table_name]


def validate_table_and_keys(table_name: str, sort_key: Optional[str]):
    if table_name not in tables:
        raise HTTPException(status_code=404, detail=f"Table '{table_name}' not found")
    table_def = tables[table_name]
    if table_def.get("sort_key") and not sort_key:
        raise HTTPException(
            status_code=400,
            detail=f"Table '{table_name}' requires sort_key '{table_def['sort_key']}'",
        )


def get_shard_leader(shard_id: str) -> dict[str, str]:
    replicas = shard_replicas.get(shard_id, {}).values()
    for r in replicas:
        if r["role"] == "leader":
            return r
    raise HTTPException(status_code=503, detail=f"No leader found for {shard_id}")


async def read_with_quorum(shard_id: str, table_name: str, partition_key: str, sort_key: Optional[str]) -> dict:
    replicas = list(shard_replicas.get(shard_id, {}).values())
    if not replicas:
        raise HTTPException(status_code=503, detail=f"No replicas for {shard_id}")

    # Перемішуємо список реплік, щоб рівномірно розподіляти читання між лідером і фолловерами
    random.shuffle(replicas)
    params = {"sort_key": sort_key} if sort_key else {}
    responses = []

    async with httpx.AsyncClient() as client:
        idx = 0
        while len(responses) < quorum_config["R"] and idx < len(replicas):
            needed = quorum_config["R"] - len(responses)
            batch = replicas[idx : idx + needed]
            idx += needed
            tasks = [
                client.get(
                    f"{r['url']}/internal/{table_name}/items/{partition_key}",
                    params=params,
                    timeout=2.0,
                )
                for r in batch
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for res in results:
                if isinstance(res, httpx.Response) and res.status_code == 200:
                    responses.append(res.json())

    if len(responses) < quorum_config["R"]:
        raise HTTPException(
            status_code=503,
            detail=f"Read quorum R={quorum_config['R']} not reached (only {len(responses)}/{len(replicas)} replicas alive)",
        )

    # Обираємо відповідь із найбільшим номером версії seq
    freshest = max(responses, key=lambda r: r["seq"])
    freshest["quorum_r"] = quorum_config["R"]
    freshest["polled_nodes"] = [r["node_id"] for r in responses]
    return freshest


@app.post("/tables/{table_name}/items", status_code=201)
async def create_item(table_name: str, item: ItemCreate):
    validate_table_and_keys(table_name, item.sort_key)
    shard_id = hash_ring.get_shard(item.partition_key)
    leader = get_shard_leader(shard_id)

    try:
        async with httpx.AsyncClient() as client:
            resp = await client.post(
                f"{leader['url']}/internal/{table_name}/items",
                params={"w": quorum_config["W"]},
                json=item.model_dump(),
                timeout=5.0,
            )
    except httpx.RequestError:
        raise HTTPException(status_code=503, detail=f"Leader {leader['node_id']} is unreachable")

    if resp.status_code != 201:
        raise HTTPException(status_code=resp.status_code, detail=resp.text)
    return resp.json()


@app.head("/tables/{table_name}/items/{partition_key}")
async def exists_item(table_name: str, partition_key: str, sort_key: Optional[str] = None):
    validate_table_and_keys(table_name, sort_key)
    shard_id = hash_ring.get_shard(partition_key)
    freshest = await read_with_quorum(shard_id, table_name, partition_key, sort_key)
    if not freshest["found"]:
        raise HTTPException(status_code=404, detail="Item not found")
    return Response(status_code=200)


@app.get("/tables/{table_name}/items/{partition_key}")
async def read_item(table_name: str, partition_key: str, sort_key: Optional[str] = None):
    validate_table_and_keys(table_name, sort_key)
    shard_id = hash_ring.get_shard(partition_key)
    freshest = await read_with_quorum(shard_id, table_name, partition_key, sort_key)
    if not freshest["found"]:
        raise HTTPException(status_code=404, detail="Item not found")
    return freshest


@app.delete("/tables/{table_name}/items/{partition_key}", status_code=204)
async def delete_item(table_name: str, partition_key: str, sort_key: Optional[str] = None):
    validate_table_and_keys(table_name, sort_key)
    shard_id = hash_ring.get_shard(partition_key)
    leader = get_shard_leader(shard_id)
    params: dict[str, Any] = {"w": quorum_config["W"]}
    if sort_key:
        params["sort_key"] = sort_key

    try:
        async with httpx.AsyncClient() as client:
            resp = await client.delete(
                f"{leader['url']}/internal/{table_name}/items/{partition_key}",
                params=params,
                timeout=5.0,
            )
    except httpx.RequestError:
        raise HTTPException(status_code=503, detail=f"Leader {leader['node_id']} is unreachable")

    if resp.status_code == 404:
        raise HTTPException(status_code=404, detail="Item not found")
    if resp.status_code != 204:
        raise HTTPException(status_code=resp.status_code, detail=resp.text)
    return Response(status_code=204)