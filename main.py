"""Prefect v3 マルチプロセス処理の動作確認スクリプト.

以下の4パターンを比較実行する:
1. 逐次実行 (タスクを直接呼び出し)
2. ThreadPoolTaskRunner (スレッド並行)
3. ProcessPoolTaskRunner (プロセス並列)
4. ProcessPoolTaskRunner + wait_for (並列の中で順序制御)
5. ProcessPoolTaskRunner + データ依存 (futureを引数に渡して連鎖)
"""

import math
import os
import time

from prefect import flow, task
from prefect.futures import wait
from prefect.task_runners import ProcessPoolTaskRunner, ThreadPoolTaskRunner


# --- CPU-bound なタスク ---
@task
def heavy_computation(n: int) -> dict:
    """素数判定を繰り返すCPU-boundな処理."""
    pid = os.getpid()
    start = time.perf_counter()
    count = 0
    for i in range(2, n):
        if all(i % j != 0 for j in range(2, int(math.sqrt(i)) + 1)):
            count += 1
    elapsed = time.perf_counter() - start
    return {"n": n, "primes": count, "pid": pid, "elapsed": round(elapsed, 3)}


@task
def step(name: str, duration: float = 0.5) -> dict:
    """ステップ名と所要時間を返すタスク."""
    pid = os.getpid()
    start = time.perf_counter()
    end_time = start + duration
    while time.perf_counter() < end_time:
        pass
    elapsed = time.perf_counter() - start
    print(f"  [{name}] done (pid={pid}, {elapsed:.3f}s)")
    return {"name": name, "pid": pid, "elapsed": round(elapsed, 3)}


@task
def fetch_data(source: str) -> list[int]:
    """データ取得を模擬するタスク."""
    pid = os.getpid()
    time.sleep(0.3)
    data = [i * hash(source) % 100 for i in range(1, 6)]
    print(f"  [fetch:{source}] -> {data} (pid={pid})")
    return data


@task
def transform(data: list[int], multiplier: int) -> list[int]:
    """データ変換を模擬するタスク."""
    pid = os.getpid()
    time.sleep(0.2)
    result = [x * multiplier for x in data]
    print(f"  [transform x{multiplier}] {data} -> {result} (pid={pid})")
    return result


@task
def aggregate(dataset_a: list[int], dataset_b: list[int]) -> dict:
    """2つのデータセットを集約するタスク."""
    pid = os.getpid()
    time.sleep(0.1)
    result = {
        "merged": sorted(dataset_a + dataset_b),
        "sum": sum(dataset_a) + sum(dataset_b),
        "count": len(dataset_a) + len(dataset_b),
    }
    print(f"  [aggregate] sum={result['sum']}, count={result['count']} (pid={pid})")
    return result


# --- 1. 逐次実行 ---
@flow(log_prints=True)
def sequential_flow():
    """タスクを直接呼び出して逐次実行."""
    print("=== 逐次実行 ===")
    start = time.perf_counter()
    results = [heavy_computation(n) for n in [200_000, 300_000, 400_000, 500_000]]
    total = time.perf_counter() - start
    for r in results:
        print(f"  n={r['n']:>6}, primes={r['primes']:>5}, pid={r['pid']}, {r['elapsed']}s")
    print(f"  合計: {total:.3f}s\n")


# --- 2. ThreadPoolTaskRunner ---
@flow(task_runner=ThreadPoolTaskRunner(max_workers=4), log_prints=True)
def thread_flow():
    """スレッドプールで並行実行 (GILの影響でCPU-boundには効果薄)."""
    print("=== ThreadPoolTaskRunner (4 workers) ===")
    start = time.perf_counter()
    futures = heavy_computation.map([200_000, 300_000, 400_000, 500_000])
    wait(futures)
    results = [f.result() for f in futures]
    total = time.perf_counter() - start
    for r in results:
        print(f"  n={r['n']:>6}, primes={r['primes']:>5}, pid={r['pid']}, {r['elapsed']}s")
    print(f"  合計: {total:.3f}s\n")


# --- 3. ProcessPoolTaskRunner ---
@flow(task_runner=ProcessPoolTaskRunner(max_workers=4), log_prints=True)
def process_flow():
    """プロセスプールで並列実行 (CPU-boundに効果的)."""
    print("=== ProcessPoolTaskRunner (4 workers) ===")
    start = time.perf_counter()
    futures = heavy_computation.map([200_000, 300_000, 400_000, 500_000])
    wait(futures)
    results = [f.result() for f in futures]
    total = time.perf_counter() - start
    for r in results:
        print(f"  n={r['n']:>6}, primes={r['primes']:>5}, pid={r['pid']}, {r['elapsed']}s")
    print(f"  合計: {total:.3f}s\n")


# --- 4. ProcessPoolTaskRunner + wait_for による順序制御 ---
@flow(task_runner=ProcessPoolTaskRunner(max_workers=4), log_prints=True)
def dag_flow():
    """並列実行の中で wait_for を使って依存関係(DAG)を構築.

    実行順序:
        A ──→ C ──→ E
        B ──→ D ──↗
    - A, B は並列で開始
    - C は A の完了を待つ
    - D は B の完了を待つ
    - E は C, D 両方の完了を待つ
    """
    print("=== ProcessPool + wait_for (DAG) ===")
    print("  依存関係: A→C→E, B→D→E")
    start = time.perf_counter()

    # A, B: 並列で即座に開始
    a = step.submit("A", 0.5)
    b = step.submit("B", 0.5)

    # C は A の完了を待つ, D は B の完了を待つ
    c = step.submit("C", 0.5, wait_for=[a])
    d = step.submit("D", 0.5, wait_for=[b])

    # E は C, D 両方の完了を待つ
    e = step.submit("E", 0.5, wait_for=[c, d])

    wait([a, b, c, d, e])
    total = time.perf_counter() - start
    print(f"  合計: {total:.3f}s (理論最短: ~1.5s = 3段 × 0.5s)\n")


# --- 5. データ依存による暗黙的DAG ---
@flow(task_runner=ProcessPoolTaskRunner(max_workers=4), log_prints=True)
def data_dependency_flow():
    """futureを引数に渡すことでデータ依存関係を構築.

    wait_for との違い:
    - wait_for: 実行順序のみ制御。データは渡さない。
    - future引数: 前のタスクの戻り値が自動的に解決されて引数に渡る。

    実行順序:
        fetch("API-A") ──→ transform(x2) ──┐
                                            ├──→ aggregate
        fetch("API-B") ──→ transform(x3) ──┘
    """
    print("=== ProcessPool + データ依存 (future引数) ===")
    print("  fetch(A) → transform(x2) ─┐")
    print("                             ├→ aggregate")
    print("  fetch(B) → transform(x3) ─┘")
    start = time.perf_counter()

    # fetch: 並列で開始
    raw_a = fetch_data.submit("API-A")
    raw_b = fetch_data.submit("API-B")

    # transform: futureを直接引数に渡す → fetchの完了を自動で待つ
    transformed_a = transform.submit(raw_a, 2)
    transformed_b = transform.submit(raw_b, 3)

    # aggregate: 両方のtransformの結果を受け取る
    result = aggregate.submit(transformed_a, transformed_b)

    final = result.result()
    total = time.perf_counter() - start
    print(f"  結果: {final}")
    print(f"  合計: {total:.3f}s (理論最短: ~0.6s = fetch 0.3s + transform 0.2s + aggregate 0.1s)\n")


# --- メインフロー ---
@flow(log_prints=True)
def comparison_flow():
    """5パターンの実行方式を比較."""
    print("Prefect v3 マルチプロセス処理 動作確認\n")
    sequential_flow()
    thread_flow()
    process_flow()
    dag_flow()
    data_dependency_flow()
    print("完了!")


if __name__ == "__main__":
    comparison_flow()
