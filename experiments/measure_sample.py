"""One cold-setup sample; the campaign runner owns warmups and repetitions.

Python startup/imports are outside the timer. Input CSV loading, method setup,
output allocation, distribution and complete result collection are inside.
Cluster teardown, checksum, validation and diagnostics are outside.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
from time import perf_counter

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
for key in list(os.environ):
    if key.startswith(("OMP_", "GOMP_", "KMP_")):
        del os.environ[key]
os.environ.update(OMP_DYNAMIC="FALSE", OMP_NUM_THREADS="1", OMP_THREAD_LIMIT="16",
                  OMP_PROC_BIND="FALSE", OMP_MAX_ACTIVE_LEVELS="1", OMP_WAIT_POLICY="PASSIVE",
                  OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1", BLIS_NUM_THREADS="1",
                  NUMEXPR_NUM_THREADS="1")
import numpy as np
from distributed import Client
from assignment4.distributed import (create_local_cluster, multiply_distributed,
                                    worker_information, worker_transfer_counters)
from assignment4.native import multiply_basic, multiply_parallel, native_library
from assignment4.resources import ProcessMemorySampler

def measure(method, size, resources, input_dir, memory_limit, interval):
    if size < 1 or resources < 1 or (method == "basic" and resources != 1):
        raise ValueError("Invalid size or resource count")
    cluster = client = None
    inventory = {}
    result_details = {}
    counters_before = {}
    sampler = ProcessMemorySampler(interval).start()
    try:
        total_start = perf_counter()
        start = perf_counter()
        a = np.loadtxt(input_dir/f"A_{size}.csv", delimiter=",", dtype=np.int32, ndmin=2)
        b = np.loadtxt(input_dir/f"B_{size}.csv", delimiter=",", dtype=np.int32, ndmin=2)
        if a.shape != (size,size) or b.shape != (size,size):
            raise ValueError("Input dimensions differ from requested size")
        input_seconds = perf_counter()-start
        start = perf_counter()
        if method == "distributed":
            cluster = create_local_cluster(resources, memory_limit)
            client = Client(cluster)
            client.wait_for_workers(resources, timeout=30)
            inventory = client.run(worker_information)
            if len(inventory) != resources or len({w["pid"] for w in inventory.values()}) != resources:
                raise RuntimeError("Unexpected computation worker count")
            if any(w["threads"] != 1 or w["native_thread_controls"]["OMP_THREAD_LIMIT"] != "1"
                   for w in inventory.values()):
                raise RuntimeError("Unexpected worker threading configuration: " + json.dumps(inventory))
            counters_before = client.run(worker_transfer_counters)
        else:
            native_library()
        setup_seconds = perf_counter()-start
        start = perf_counter()
        actual = 1
        if method == "basic":
            output = multiply_basic(a,b)
        elif method == "parallel":
            output,actual = multiply_parallel(a,b,resources)
            if actual != resources:
                raise RuntimeError("Native thread count differs from requested count")
        else:
            result_details = multiply_distributed(client,a,b)
            output = result_details.pop("matrix")
            if result_details["active_workers"] != resources:
                raise RuntimeError("Not all requested computation workers were active")
        execution_seconds = perf_counter()-start
        end_to_end = perf_counter()-total_start
        sampler.stop()
        # Diagnostics after the primary boundary must not be added to its time.
        transfers = {}
        if client is not None:
            after = client.run(worker_transfer_counters)
            transfers = {address:{key:after[address][key]-values[key] for key in values}
                         for address,values in counters_before.items()}
        return {"method":method,"size":size,"requested_resources":resources,
                "actual_threads":actual if method != "distributed" else 1,
                "actual_workers":len(inventory),"physical_machines":1,
                "timing_mode":"cold_method_setup_to_collected_result",
                "end_to_end_seconds":end_to_end,"input_load_seconds":input_seconds,
                "setup_seconds":setup_seconds,"execution_seconds":execution_seconds,
                "checksum":int(output.sum(dtype=np.int64)),
                "result_sha256":hashlib.sha256(output.tobytes(order="C")).hexdigest(),
                "numeric_type":"int32","logical_matrix_storage_bytes":12*size*size,
                "memory":sampler.report(inventory),"worker_inventory":inventory,
                "distributed_details":result_details,"worker_transfer_counter_deltas":transfers,
                "transfer_counter_scope":"Dask get_data task-size accounting; excludes input scatter coverage and protocol overhead; not wire bytes or physical-network cost"}
    finally:
        if sampler.stopped is None:
            sampler.stop()
        if client is not None:
            client.close()
        if cluster is not None:
            cluster.close()

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--method",choices=("basic","parallel","distributed"),required=True)
    parser.add_argument("--size",type=int,required=True)
    parser.add_argument("--resources",type=int,default=1)
    parser.add_argument("--input-dir",type=Path,default=ROOT/"data/generated")
    parser.add_argument("--worker-memory-limit",type=int,default=536870912)
    parser.add_argument("--memory-interval",type=float,default=0.01)
    args = parser.parse_args()
    sample = measure(args.method,args.size,args.resources,args.input_dir,
                     args.worker_memory_limit,args.memory_interval)
    print("SAMPLE_JSON:"+json.dumps(sample),flush=True)

if __name__ == "__main__":
    main()
