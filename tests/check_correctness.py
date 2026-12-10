"""Independent exact reference checks; NOT a performance campaign."""
import json
import hashlib
from importlib import metadata
import os
from pathlib import Path
import random
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
# Set limits before importing numerical libraries or spawning worker processes.
for key in ("OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "BLIS_NUM_THREADS",
            "NUMEXPR_NUM_THREADS"):
    os.environ[key] = "1"
import numpy as np
from distributed import Client
from assignment4.native import multiply_basic, multiply_rows, multiply_parallel
from assignment4.distributed import create_local_cluster, multiply_distributed, worker_information

def reference(a, b):
    n = len(a)
    return np.array([[sum(int(a[i,k])*int(b[k,j]) for k in range(n))
                      for j in range(n)] for i in range(n)], dtype=np.int32)

def cases():
    rng = random.Random(42)
    result = [
        ("known", np.array([[1,2],[3,4]],dtype=np.int32), np.array([[5,6],[7,8]],dtype=np.int32)),
        ("zero", np.zeros((3,3),dtype=np.int32), np.full((3,3),10,dtype=np.int32)),
        ("identity", np.eye(5,dtype=np.int32), np.arange(25,dtype=np.int32).reshape(5,5)%11),
    ]
    for n in (1,7,32,33):
        a = np.array([[rng.randint(0,10) for _ in range(n)] for _ in range(n)],dtype=np.int32)
        b = np.array([[rng.randint(0,10) for _ in range(n)] for _ in range(n)],dtype=np.int32)
        result.append((f"random_{n}",a,b))
    return result

def main():
    inputs = cases()
    count = 0
    for label, a, b in inputs:
        expected = reference(a,b)
        for output in (multiply_basic(a,b),multiply_rows(a,b)):
            np.testing.assert_array_equal(output,expected,err_msg=label)
            count += 1
        for threads in (1,2,4):
            output,actual = multiply_parallel(a,b,threads)
            if actual != threads:
                raise AssertionError(f"Requested {threads} threads, got {actual}")
            np.testing.assert_array_equal(output,expected,err_msg=label)
            count += 1
    worker_records = []
    for workers in (1,2,4):
        with create_local_cluster(workers) as cluster, Client(cluster) as client:
            client.wait_for_workers(workers,timeout=30)
            inventory = client.run(worker_information)
            if len({item["pid"] for item in inventory.values()}) != workers:
                raise AssertionError("Workers are not distinct processes")
            if any(item["threads"] != 1 for item in inventory.values()):
                raise AssertionError("Expected one Dask thread per worker")
            for item in inventory.values():
                if item["native_thread_controls"]["OMP_THREAD_LIMIT"] != "1":
                    raise AssertionError("Unexpected native worker thread limit")
            worker_records.append({"workers": workers,"inventory": inventory})
            for label,a,b in inputs:
                result = multiply_distributed(client,a,b)
                np.testing.assert_array_equal(result["matrix"],reference(a,b),err_msg=label)
                parts = result["partitions"]
                covered = [i for part in parts for i in range(part["start"],part["stop"])]
                if covered != list(range(len(a))):
                    raise AssertionError("Missing or overlapping row partitions")
                for part,task in zip(parts,result["task_processes"]):
                    if part["worker"] != task["worker"] or task["pid"] != inventory[task["worker"]]["pid"]:
                        raise AssertionError("Task placement differs from its assigned worker")
                count += 1
    # Invalid values/types/shapes must be rejected before reaching the C API.
    for bad in (np.array([[-1]],dtype=np.int32),np.array([[11]],dtype=np.int32),
                np.ones((1,1),dtype=np.float64),np.ones((2,3),dtype=np.int32)):
        try:
            multiply_basic(bad,np.ones((1,1),dtype=np.int32))
        except ValueError:
            pass
        else:
            raise AssertionError("Invalid input was accepted")
    report = {"purpose":"Correctness and worker placement only; not benchmark evidence",
              "full_output_checks":count,"invalid_input_checks":4,
              "build":json.loads((ROOT/"build/build_metadata.json").read_text()),
              "packages":{name:metadata.version(name) for name in ("dask","distributed","numpy","psutil")},
              "source_sha256":{str(path.relative_to(ROOT)):hashlib.sha256(path.read_bytes()).hexdigest()
                               for path in [ROOT/"c/matrix_kernels.c", *sorted((ROOT/"assignment4").glob("*.py")), Path(__file__).resolve()]},
              "reference":"Independent Python integer i-j-k loops",
              "worker_records":worker_records,"physical_machines":1,
              "local_execution_instructor_permission":"pending"}
    output = ROOT / "results/validation/correctness.json"
    output.parent.mkdir(parents=True,exist_ok=True)
    output.write_text(json.dumps(report,indent=2)+"\n")
    print(f"PASS: {count} full-output checks, 4 invalid-input checks; distinct processes and row placement verified")

if __name__ == "__main__":
    main()
