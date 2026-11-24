import os
import json
import asyncio
from typing import Any, Optional
from contextlib import asynccontextmanager
import httpx
from fastapi import FastAPI, HTTPException, Response
from pydantic import BaseModel

SHARD_ID = os.getenv("SHARD_ID", "shard-1")
NODE_ID = os.getenv("NODE_ID", "shard-1-leader")
ROLE = os.getenv("ROLE", "leader")  # "leader" або "follower"
NODE_URL = os.getenv("NODE_URL", "http://localhost:8001")
LEADER_URL = os.getenv("LEADER_URL", "http://shard-1-leader:8001")
COORDINATOR_URL = os.getenv("COORDINATOR_URL", "http://localhost:8000")
DATA_DIR = os.getenv("DATA_DIR", "/data")

WAL_PATH = os.path.join(DATA_DIR, "wal.log")
OFFSET_PATH = os.path.join(DATA_DIR, f"{NODE_ID}.offset")

# Сховище в пам'яті: {table_name: {comp_key: {"value": ..., "seq": int, "deleted": bool}}}
storage: dict[str, dict[str, dict[str, Any]]] = {}
current_seq: int = 0
current_offset: int = 0
follower_acks: dict[str, int] = {}  # {follower_node_id: applied_seq}
wal_lock = asyncio.Lock()


def make_composite_key(partition_key: str, sort_key: Optional[str] = None) -> str:
    return f"{partition_key}#{sort_key}" if sort_key else partition_key


def apply_record(rec: dict[str, Any]):
    global current_seq
    table = storage.setdefault(rec["table_name"], {})
    comp_key = rec["comp_key"]
    seq = rec["seq"]

    if rec["op"] == "PUT":
        table[comp_key] = {
            "partition_key": rec["partition_key"],
            "sort_key": rec.get("sort_key"),
            "value": rec["value"],
            "seq": seq,
            "deleted": False,
        }
    elif rec["op"] == "DELETE":
        table[comp_key] = {
            "partition_key": rec["partition_key"],
            "sort_key": rec.get("sort_key"),
            "value": None,
            "seq": seq,
            "deleted": True,
        }

    if seq > current_seq:
        current_seq = seq


def save_offset(offset: int, seq: int):
    tmp_path = f"{OFFSET_PATH}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump({"offset": offset, "seq": seq}, f)
    os.replace(tmp_path, OFFSET_PATH)


def load_offset() -> tuple[int, int]:
    if not os.path.exists(OFFSET_PATH):
        return 0, 0
    with open(OFFSET_PATH, "r", encoding="utf-8") as f:
        data = json.load(f)
        return int(data.get("offset", 0)), int(data.get("seq", 0))


async def tail_wal_loop():
    """Фоновий процес фолловера: читає нові записи з WAL починаючи з поточного offset."""
    global current_offset
    while True:
        try:
            if os.path.exists(WAL_PATH) and os.path.getsize(WAL_PATH) > current_offset:
                synced = False
                with open(WAL_PATH, "r", encoding="utf-8") as f:
                    f.seek(current_offset)
                    while True:
                        line = f.readline()
                        if not line or not line.endswith("\n"):
                            break
                        rec = json.loads(line)
                        apply_record(rec)
                        current_offset = f.tell()
                        synced = True

                if synced:
                    save_offset(current_offset, current_seq)
                    print(f"[{NODE_ID}] Досинхронізовано до seq={current_seq}, offset={current_offset}")
                    try:
                        async with httpx.AsyncClient() as client:
                            await client.post(
                                f"{LEADER_URL}/internal/ack",
                                json={"node_id": NODE_ID, "applied_seq": current_seq},
                                timeout=1.0,
                            )
                    except Exception:
                        pass
        except Exception as e:
            print(f"[{NODE_ID}] Помилка читання WAL: {e}")
        await asyncio.sleep(0.02)


async def register_with_coordinator():
    payload = {
        "shard_id": SHARD_ID,
        "node_id": NODE_ID,
        "role": ROLE,
        "url": NODE_URL,
    }
    for attempt in range(1, 15):
        try:
            async with httpx.AsyncClient() as client:
                resp = await client.post(f"{COORDINATOR_URL}/shards/register", json=payload, timeout=3.0)
                if resp.status_code == 200:
                    print(f"[{NODE_ID}] Зареєстровано в координаторі ({SHARD_ID}, role={ROLE})")
                    return
        except Exception as e:
            print(f"[{NODE_ID}] Спроба {attempt}/15 реєстрації: {e}")
        await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global current_offset
    os.makedirs(DATA_DIR, exist_ok=True)

    if ROLE == "leader":
        if os.path.exists(WAL_PATH):
            with open(WAL_PATH, "r", encoding="utf-8") as f:
                for line in f:
                    if line.strip():
                        apply_record(json.loads(line))
                current_offset = f.tell()
            print(f"[{NODE_ID}] Leader відновив {current_seq} записів із WAL (offset={current_offset})")
    else:
        saved_offset, saved_seq = load_offset()
        if os.path.exists(WAL_PATH) and saved_offset > 0:
            # Відновлюємо стан пам'яті до збереженого offset, а далі читаємо лише нові байти
            with open(WAL_PATH, "r", encoding="utf-8") as f:
                while f.tell() < saved_offset:
                    line = f.readline()
                    if not line:
                        break
                    apply_record(json.loads(line))
            current_offset = saved_offset
            print(f"[{NODE_ID}] Перезапуск фолловера: продовжуємо WAL з offset={current_offset} (seq={saved_seq})")
        asyncio.create_task(tail_wal_loop())

    asyncio.create_task(register_with_coordinator())
    yield


app = FastAPI(title=f"KV Store Replica ({NODE_ID} - {ROLE})", lifespan=lifespan)


class ItemPayload(BaseModel):
    partition_key: str
    sort_key: Optional[str] = None
    value: Any


class AckPayload(BaseModel):
    node_id: str
    applied_seq: int


@app.post("/internal/ack")
def receive_ack(ack: AckPayload):
    if ack.applied_seq > follower_acks.get(ack.node_id, 0):
        follower_acks[ack.node_id] = ack.applied_seq
    return {"status": "ok"}


@app.get("/internal/status")
def node_status():
    return {
        "shard_id": SHARD_ID,
        "node_id": NODE_ID,
        "role": ROLE,
        "applied_seq": current_seq,
        "wal_offset": current_offset,
        "follower_acks": follower_acks if ROLE == "leader" else None,
    }


async def append_and_wait_quorum(rec_base: dict[str, Any], w: int) -> tuple[int, int]:
    global current_offset
    if ROLE != "leader":
        raise HTTPException(status_code=400, detail="Writes must be sent to the shard leader")

    async with wal_lock:
        seq = current_seq + 1
        rec = {"seq": seq, **rec_base}
        line = json.dumps(rec, ensure_ascii=False) + "\n"
        with open(WAL_PATH, "a", encoding="utf-8") as f:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())
            current_offset = f.tell()
        apply_record(rec)

    # Перевірка кворуму запису W (лідер + щонайменше W-1 фолловерів)
    deadline = asyncio.get_event_loop().time() + 1.5
    while True:
        confirmed = 1 + sum(1 for ack_seq in follower_acks.values() if ack_seq >= seq)
        if confirmed >= w:
            return seq, confirmed
        if asyncio.get_event_loop().time() >= deadline:
            raise HTTPException(
                status_code=503,
                detail=f"Write quorum W={w} not reached (confirmed {confirmed}/3 replicas)",
            )
        await asyncio.sleep(0.01)


@app.post("/internal/{table_name}/items", status_code=201)
async def create_item(table_name: str, item: ItemPayload, w: int = 2):
    comp_key = make_composite_key(item.partition_key, item.sort_key)
    seq, confirmed = await append_and_wait_quorum(
        {
            "op": "PUT",
            "table_name": table_name,
            "partition_key": item.partition_key,
            "sort_key": item.sort_key,
            "comp_key": comp_key,
            "value": item.value,
        },
        w=w,
    )
    return {
        "shard_id": SHARD_ID,
        "leader_node": NODE_ID,
        "seq": seq,
        "quorum_w": w,
        "confirmed_replicas": confirmed,
        "partition_key": item.partition_key,
        "sort_key": item.sort_key,
        "value": item.value,
    }


@app.get("/internal/{table_name}/items/{partition_key}")
def read_item(table_name: str, partition_key: str, sort_key: Optional[str] = None):
    comp_key = make_composite_key(partition_key, sort_key)
    entry = storage.get(table_name, {}).get(comp_key)
    if not entry or entry.get("deleted"):
        return {
            "found": False,
            "seq": entry["seq"] if entry else 0,
            "shard_id": SHARD_ID,
            "node_id": NODE_ID,
            "role": ROLE,
            "partition_key": partition_key,
            "sort_key": sort_key,
            "value": None,
        }
    return {
        "found": True,
        "seq": entry["seq"],
        "shard_id": SHARD_ID,
        "node_id": NODE_ID,
        "role": ROLE,
        "partition_key": partition_key,
        "sort_key": sort_key,
        "value": entry["value"],
    }


@app.delete("/internal/{table_name}/items/{partition_key}", status_code=204)
async def delete_item(table_name: str, partition_key: str, sort_key: Optional[str] = None, w: int = 2):
    comp_key = make_composite_key(partition_key, sort_key)
    entry = storage.get(table_name, {}).get(comp_key)
    if not entry or entry.get("deleted"):
        raise HTTPException(status_code=404, detail="Item not found")

    await append_and_wait_quorum(
        {
            "op": "DELETE",
            "table_name": table_name,
            "partition_key": partition_key,
            "sort_key": sort_key,
            "comp_key": comp_key,
            "value": None,
        },
        w=w,
    )
    return Response(status_code=204)