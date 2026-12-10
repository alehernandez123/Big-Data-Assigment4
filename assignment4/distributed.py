"""Dask row-partitioned multiplication on one explicitly labelled local machine.

No benchmark or cluster is started on import. The small correctness tests do
not claim instructor approval for a local performance study.
"""
import logging
import os
import socket
from time import perf_counter
import numpy as np
from distributed import Client, LocalCluster, get_worker, wait
from assignment4.native import multiply_rows, native_library, validate_pair

THREAD_CONTROLS = {
    "OMP_NUM_THREADS": "1", "OMP_DYNAMIC": "FALSE", "OMP_THREAD_LIMIT": "1",
    "OMP_MAX_ACTIVE_LEVELS": "1", "OMP_PROC_BIND": "FALSE",
    "OMP_WAIT_POLICY": "PASSIVE", "OPENBLAS_NUM_THREADS": "1",
    "MKL_NUM_THREADS": "1", "BLIS_NUM_THREADS": "1", "NUMEXPR_NUM_THREADS": "1",
}

def worker_information(dask_worker=None):
    native_library()  # Check that every process can load the same native kernel.
    return {"pid": os.getpid(), "hostname": socket.gethostname(),
            "threads": dask_worker.state.nthreads,
            "native_thread_controls": {key: os.environ.get(key) for key in THREAD_CONTROLS}}

def create_local_cluster(workers, memory_limit=536870912):
    if isinstance(workers, bool) or not isinstance(workers, int) or workers < 1:
        raise ValueError("Worker count must be a positive integer")
    # Apply limits while child processes spawn; restore the client environment.
    controlled = set(THREAD_CONTROLS) | {
        key for key in os.environ if key.startswith(("OMP_", "GOMP_", "KMP_"))}
    previous = {key: os.environ.get(key) for key in controlled}
    try:
        for key in controlled:
            os.environ.pop(key, None)
        os.environ.update(THREAD_CONTROLS)
        return LocalCluster(n_workers=workers, threads_per_worker=1, processes=True,
                            host="127.0.0.1", protocol="tcp", dashboard_address=None,
                            memory_limit=memory_limit, silence_logs=logging.ERROR,
                            env=THREAD_CONTROLS)
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value

def compute_row_block(start, a_rows, b):
    started = perf_counter()
    output = multiply_rows(a_rows, b)
    task_seconds = perf_counter() - started
    return {"start": start, "matrix": output,
            "worker": get_worker().address, "pid": os.getpid(),
            "task_seconds": task_seconds}

def multiply_distributed(client, a, b):
    phase_start = perf_counter()
    a, b = validate_pair(a, b)
    n = a.shape[0]
    addresses = sorted(client.scheduler_info()["workers"])
    if not addresses:
        raise ValueError("No computation workers are available")
    prepare_seconds = perf_counter() - phase_start
    held = []
    try:
        phase_start = perf_counter()
        b_future = client.scatter([b], broadcast=True, hash=False)[0]
        held.append(b_future)
        broadcast_seconds = perf_counter() - phase_start
        phase_start = perf_counter()
        tasks = []
        partitions = []
        for index, address in enumerate(addresses):
            start = index*n//len(addresses)
            stop = (index+1)*n//len(addresses)
            if start == stop:  # More configured workers than rows: some stay idle.
                continue
            block = np.ascontiguousarray(a[start:stop])
            a_future = client.scatter([block], workers=[address], hash=False)[0]
            held.append(a_future)
            task = client.submit(compute_row_block, start, a_future, b_future,
                                 workers=[address], allow_other_workers=False, pure=False)
            held.append(task)
            tasks.append(task)
            partitions.append({"start": start, "stop": stop, "worker": address})
        scatter_submit_seconds = perf_counter() - phase_start
        phase_start = perf_counter()
        wait(tasks)
        completion_wait_seconds = perf_counter() - phase_start
        phase_start = perf_counter()
        blocks = sorted(client.gather(tasks), key=lambda block: block["start"])
        output = np.concatenate([block["matrix"] for block in blocks], axis=0)
        if output.shape != (n, n):
            raise RuntimeError("Incomplete result collection")
        return {"matrix": output, "partitions": partitions,
                "task_processes": [{"worker": block["worker"], "pid": block["pid"]}
                                   for block in blocks],
                "configured_workers": len(addresses), "active_workers": len(blocks),
                "physical_machines": 1,
                "phases": {"client_prepare_seconds": prepare_seconds,
                           "broadcast_api_seconds": broadcast_seconds,
                           "scatter_submit_seconds": scatter_submit_seconds,
                           "completion_wait_seconds": completion_wait_seconds,
                           "gather_assembly_seconds": perf_counter() - phase_start},
                "worker_tasks": [{"worker": block["worker"], "pid": block["pid"],
                                  "task_seconds": block["task_seconds"]} for block in blocks],
                "logical_input_payload_bytes": int(a.nbytes + len(addresses)*b.nbytes),
                "logical_result_payload_bytes": int(output.nbytes)}
    finally:
        for future in held:
            future.release()


def worker_transfer_counters(dask_worker=None):
    """Dask-accounted get_data sizes/counts, NOT bytes measured on the wire."""
    return {"outgoing_task_bytes_total": dask_worker.transfer_outgoing_bytes_total,
            "outgoing_requests_total": dask_worker.transfer_outgoing_count_total}
