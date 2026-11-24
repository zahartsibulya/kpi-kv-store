import time
import statistics
import httpx

BASE_URL = "http://localhost:8000"
NUM_OPS = 200


def percentile(data: list[float], p: float) -> float:
    sorted_d = sorted(data)
    idx = int(len(sorted_d) * p / 100)
    return sorted_d[min(idx, len(sorted_d) - 1)]


def run_workload(label: str, w: int, r: int):
    with httpx.Client(base_url=BASE_URL, timeout=10.0) as client:
        client.post("/quorum", json={"W": w, "R": r})

        # 1. Замір WRITE (CREATE)
        write_latencies = []
        t_start = time.perf_counter()
        for i in range(NUM_OPS):
            t0 = time.perf_counter()
            resp = client.post(
                "/tables/bench/items",
                json={
                    "partition_key": f"user_{i}",
                    "sort_key": "ord_1",
                    "value": {"amount": i * 10},
                },
            )
            assert resp.status_code == 201, resp.text
            write_latencies.append((time.perf_counter() - t0) * 1000)
        write_total = time.perf_counter() - t_start

        # 2. Замір READ (GET)
        read_latencies = []
        t_start = time.perf_counter()
        for i in range(NUM_OPS):
            t0 = time.perf_counter()
            resp = client.get(f"/tables/bench/items/user_{i}", params={"sort_key": "ord_1"})
            assert resp.status_code == 200, resp.text
            read_latencies.append((time.perf_counter() - t0) * 1000)
        read_total = time.perf_counter() - t_start

    print(f"\n=== {label} (W={w}, R={r}) ===")
    print(
        f"WRITE ({NUM_OPS} ops): throughput = {NUM_OPS / write_total:.1f} req/s | "
        f"avg = {statistics.mean(write_latencies):.2f} ms | "
        f"p50 = {percentile(write_latencies, 50):.2f} ms | "
        f"p95 = {percentile(write_latencies, 95):.2f} ms | "
        f"p99 = {percentile(write_latencies, 99):.2f} ms"
    )
    print(
        f"READ  ({NUM_OPS} ops): throughput = {NUM_OPS / read_total:.1f} req/s | "
        f"avg = {statistics.mean(read_latencies):.2f} ms | "
        f"p50 = {percentile(read_latencies, 50):.2f} ms | "
        f"p95 = {percentile(read_latencies, 95):.2f} ms | "
        f"p99 = {percentile(read_latencies, 99):.2f} ms"
    )


if __name__ == "__main__":
    with httpx.Client(base_url=BASE_URL) as c:
        c.post("/tables", json={"table_name": "bench", "partition_key": "user_id", "sort_key": "order_id"})

    run_workload("ДО реплікації з кворумом (один вузол)", w=1, r=1)
    run_workload("ПІСЛЯ реплікації з кворумом (N=3, W=2, R=2)", w=2, r=2)

    # Повертаємо стандартні налаштування кворуму
    with httpx.Client(base_url=BASE_URL) as c:
        c.post("/quorum", json={"W": 2, "R": 2})