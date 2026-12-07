"""Section 3 benchmark: CPU-bound vs I/O-bound work under each Python mechanism.

Run:  python benchmark.py
Prints a CSV of median wall-clock times (seconds) over REPEATS runs.
"""
import asyncio
import os
import statistics
import sys
import threading
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from multiprocessing import Pool

TASKS = 8            # independent tasks per run
WORKERS = 8          # threads / processes / concurrent coroutines
CPU_N = 2_000_000    # loop iterations per CPU task
IO_DELAY = 0.5       # seconds; stands in for one network round trip
REPEATS = 5


# ---- the two workloads -------------------------------------------------------

def cpu_task(seed: int) -> int:
    """Pure-Python arithmetic: holds the GIL the whole time."""
    total = 0
    for i in range(CPU_N):
        total += (i * seed) % 7
    return total


def io_task(seed: int) -> int:
    """Blocking wait: releases the GIL like a socket read would."""
    time.sleep(IO_DELAY)
    return seed


async def io_task_async(seed: int) -> int:
    await asyncio.sleep(IO_DELAY)
    return seed


# ---- one runner per mechanism -------------------------------------------------

def run_sequential(fn):
    return [fn(i) for i in range(TASKS)]


def run_threads(fn):
    results = [None] * TASKS

    def worker(i):
        results[i] = fn(i)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(TASKS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return results


def run_processes(fn):
    with Pool(processes=WORKERS) as pool:
        return pool.map(fn, range(TASKS))


def run_thread_pool(fn):
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        return list(ex.map(fn, range(TASKS)))


def run_process_pool(fn):
    with ProcessPoolExecutor(max_workers=WORKERS) as ex:
        return list(ex.map(fn, range(TASKS)))


def run_asyncio_io(_fn):
    async def main():
        return await asyncio.gather(*(io_task_async(i) for i in range(TASKS)))
    return asyncio.run(main())


def run_asyncio_cpu(fn):
    # A coroutine that never awaits runs to completion before the next one starts.
    async def wrap(i):
        return fn(i)

    async def main():
        return await asyncio.gather(*(wrap(i) for i in range(TASKS)))
    return asyncio.run(main())


MECHANISMS = [
    ("sequential", run_sequential, run_sequential),
    ("threading", run_threads, run_threads),
    ("multiprocessing", run_processes, run_processes),
    ("ThreadPoolExecutor", run_thread_pool, run_thread_pool),
    ("ProcessPoolExecutor", run_process_pool, run_process_pool),
    ("asyncio", run_asyncio_cpu, run_asyncio_io),
]


def timed(runner, fn):
    times = []
    for _ in range(REPEATS):
        start = time.perf_counter()
        runner(fn)
        times.append(time.perf_counter() - start)
    return statistics.median(times)


if __name__ == "__main__":
    gil = getattr(sys, "_is_gil_enabled", lambda: True)()
    print(f"# Python {sys.version.split()[0]}, GIL enabled: {gil}, "
          f"cpus: {os.cpu_count()}, tasks: {TASKS}, workers: {WORKERS}")
    print("mechanism,workload,seconds")
    for name, cpu_runner, io_runner in MECHANISMS:
        print(f"{name},cpu,{timed(cpu_runner, cpu_task):.3f}", flush=True)
        print(f"{name},io,{timed(io_runner, io_task):.3f}", flush=True)
