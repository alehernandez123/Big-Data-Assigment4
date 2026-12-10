"""Tiny functional checks for timing/resource plumbing; NOT benchmark results."""
import csv
import hashlib
import json
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import psutil

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"experiments"))
from run_experiments import run_child, require_local_permission

def main():
    n=7
    rng=random.Random(42)
    a=[[rng.randint(0,10) for _ in range(n)] for _ in range(n)]
    b=[[rng.randint(0,10) for _ in range(n)] for _ in range(n)]
    reference=[[sum(a[i][k]*b[k][j] for k in range(n)) for j in range(n)] for i in range(n)]
    # Use standard-library packing: independent from NumPy and C multiplication.
    import struct
    expected_hash=hashlib.sha256(struct.pack("<"+"i"*(n*n),*(v for row in reference for v in row))).hexdigest()
    observations=[]
    with tempfile.TemporaryDirectory() as directory:
        folder=Path(directory)
        for name,matrix in (("A",a),("B",b)):
            with (folder/f"{name}_{n}.csv").open("w",newline="") as output:
                csv.writer(output).writerows(matrix)
        for method,count in (("basic",1),("parallel",2),("distributed",2)):
            args=[sys.executable,"experiments/measure_sample.py","--method",method,
                  "--size",str(n),"--resources",str(count),"--input-dir",str(folder)]
            process=subprocess.run(args,cwd=ROOT,capture_output=True,text=True,timeout=45)
            if process.returncode:
                raise AssertionError(process.stderr)
            lines=[line.removeprefix("SAMPLE_JSON:") for line in process.stdout.splitlines()
                   if line.startswith("SAMPLE_JSON:")]
            if len(lines)!=1: raise AssertionError(process.stdout)
            sample=json.loads(lines[0])
            if sample["result_sha256"]!=expected_hash:
                raise AssertionError("Result differs from independent complete reference")
            if sample["end_to_end_seconds"]<=0 or sample["memory"]["sample_count"]<2:
                raise AssertionError("Missing elapsed time or RSS samples")
            if sample["memory"]["observation_errors"]:
                raise AssertionError("RSS observation errors in functional validation")
            accounted=sum(sample[key] for key in ("input_load_seconds","setup_seconds","execution_seconds"))
            if accounted>sample["end_to_end_seconds"]+1e-6:
                raise AssertionError("Client phases exceed elapsed boundary")
            if method=="distributed":
                workers=[p for p in sample["memory"]["processes"] if p["role"]=="computation_worker"]
                if len(workers)!=count or sample["actual_workers"]!=count:
                    raise AssertionError("Missing per-worker memory")
                if len(sample["distributed_details"]["worker_tasks"])!=count:
                    raise AssertionError("Missing worker task durations")
                if len(sample["worker_transfer_counter_deltas"])!=count:
                    raise AssertionError("Missing framework transfer accounting")
            observations.append(sample)
        pid_path = folder/"timeout_child.pid"
        sleeping_parent = (
            "import subprocess,sys,time; from pathlib import Path; "
            "child=subprocess.Popen([sys.executable,'-c','import time; time.sleep(20)']); "
            f"Path({str(pid_path)!r}).write_text(str(child.pid)); time.sleep(20)"
        )
        state,code,_=run_child([sys.executable,"-c",sleeping_parent],
                              .5,folder/"timeout.stdout",folder/"timeout.stderr")
        if state!="timeout" or code==0 or not pid_path.exists():
            raise AssertionError("Timeout handling did not exercise a process tree")
        if psutil.pid_exists(int(pid_path.read_text())):
            raise AssertionError("A timed-out descendant was left running")
        # Exercise the exact campaign guard without ever launching a real campaign.
        try:
            require_local_permission({"local_execution_instructor_permission":"pending"})
        except SystemExit as error:
            if "no explicit local execution selection" not in str(error):
                raise
        else:
            raise AssertionError("Expected explicit-local-selection campaign guard")
    require_local_permission({"local_execution_instructor_permission":"pending",
                              "local_execution_user_requested":True})
    report={"purpose":"Measurement harness functional checks only, not a performance/scaling campaign",
            "input_size":n,"sample_checks":3,"timeout_check":"passed for child and descendant",
            "source_sha256":{str(path.relative_to(ROOT)):hashlib.sha256(path.read_bytes()).hexdigest()
                             for path in [ROOT/"experiments/measure_sample.py",ROOT/"experiments/run_experiments.py",
                                          ROOT/"assignment4/resources.py",ROOT/"assignment4/distributed.py",Path(__file__).resolve()]},
            "explicit_local_selection_guard":"passed","observations":observations}
    target=ROOT/"results/validation/measurement_harness.json"
    target.parent.mkdir(parents=True,exist_ok=True)
    target.write_text(json.dumps(report,indent=2)+"\n")
    print("PASS: three measurement paths, exact output hashes, per-worker RSS, timeout cleanup and explicit-local-selection guard")

if __name__=="__main__":
    main()
