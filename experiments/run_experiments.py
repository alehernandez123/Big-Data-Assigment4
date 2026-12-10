"""Run the declared Assignment 4 campaign; --dry-run does not benchmark.

Local execution is explicitly selected by the student; instructor permission
is recorded independently and is not inferred from that selection.
Every repetition is an isolated Python process with cold native/cluster setup.
"""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import random
import subprocess
import sys
from time import monotonic
import psutil

ROOT = Path(__file__).resolve().parents[1]

def run_child(arguments, timeout, stdout_path, stderr_path):
    process = subprocess.Popen(arguments,cwd=ROOT,stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE,text=True)
    try:
        stdout,stderr = process.communicate(timeout=timeout)
        status = "completed" if process.returncode == 0 else "failed"
    except subprocess.TimeoutExpired:
        # Kill only this invocation and its descendants; do not leave workers alive.
        try:
            children = psutil.Process(process.pid).children(recursive=True)
        except psutil.NoSuchProcess:
            children = []
        for child in reversed(children):
            try:
                child.kill()
            except psutil.NoSuchProcess:
                pass
        process.kill()
        stdout,stderr = process.communicate()
        psutil.wait_procs(children,timeout=5)
        status = "timeout"
    stdout_path.write_text(stdout,encoding="utf-8")
    stderr_path.write_text(stderr,encoding="utf-8")
    return status,process.returncode,stdout

def generate_inputs(config):
    folder = ROOT/"data/generated"
    folder.mkdir(parents=True,exist_ok=True)
    hashes = {}
    for size in config["matrix_sizes"]:
        rng = random.Random(config["input_seed"])
        for name in ("A","B"):
            path = folder/f"{name}_{size}.csv"
            with path.open("w",newline="",encoding="utf-8") as output:
                writer = csv.writer(output)
                for _ in range(size):
                    writer.writerow([rng.randint(config["input_minimum"],config["input_maximum"])
                                     for _ in range(size)])
            hashes[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    return hashes

def require_local_permission(config):
    if (config["local_execution_instructor_permission"] != "confirmed"
            and not config.get("local_execution_user_requested", False)):
        raise SystemExit("Local performance campaign not started: no explicit local execution selection is recorded.")

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run",action="store_true")
    args = parser.parse_args()
    config = json.loads((ROOT/"config/experiment.json").read_text())
    methods = [("basic",1)] + [("parallel",t) for t in config["parallel_thread_counts"]] + [
        ("distributed",w) for w in config["worker_counts"]]
    configurations = [(size,method,count) for size in config["matrix_sizes"]
                      for method,count in methods]
    if args.dry_run:
        print(json.dumps({"configurations":len(configurations),
              "measured_samples":len(configurations)*config["measured_repetitions"],
              "excluded_warmup_samples":len(configurations)*config["warmups"],
              "timing_mode":config["timing_mode"],"permission":config["local_execution_instructor_permission"]},indent=2))
        return
    require_local_permission(config)
    if max(config["worker_counts"]+config["parallel_thread_counts"]) > (psutil.cpu_count() or 1):
        raise ValueError("Configuration exceeds available logical processors")
    if any(n<1 or 12*n*n>config["maximum_matrix_storage_bytes"] or 100*n>2147483647
           for n in config["matrix_sizes"]):
        raise ValueError("Input size exceeds declared storage/arithmetic limits")
    output = ROOT/"results/runs"/datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    output.mkdir(parents=True)
    subprocess.run([sys.executable,"experiments/build_native.py"],cwd=ROOT,check=True,timeout=60)
    subprocess.run([sys.executable,"tests/check_correctness.py"],cwd=ROOT,check=True,timeout=60)
    subprocess.run([sys.executable,"experiments/inspect_environment.py","--output",str(output/"environment.json")],cwd=ROOT,check=True,timeout=30)
    input_hashes = generate_inputs(config)
    random.Random(config["configuration_order_seed"]).shuffle(configurations)
    sources = [*sorted((ROOT/"assignment4").glob("*.py")),*sorted((ROOT/"c").glob("*.c")),
               *sorted((ROOT/"experiments").glob("*.py")),ROOT/"requirements.txt",ROOT/"config/experiment.json"]
    metadata = {"config":config,"configuration_order":configurations,"input_sha256":input_hashes,
                "source_sha256":{str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sources},
                "build":json.loads((ROOT/"build/build_metadata.json").read_text()),
                "correctness":json.loads((ROOT/"results/validation/correctness.json").read_text())}
    (output/"metadata.json").write_text(json.dumps(metadata,indent=2)+"\n")
    deadline = monotonic()+config["maximum_seconds_per_campaign"]
    digests = {}
    fields = ["method","size","requested_resources","actual_threads","actual_workers",
              "physical_machines","timing_mode","repetition","end_to_end_seconds",
              "input_load_seconds","setup_seconds","execution_seconds","checksum",
              "result_sha256","numeric_type","logical_matrix_storage_bytes",
              "sampled_max_process_tree_rss_bytes"]
    with (output/"raw.csv").open("w",newline="") as raw, (output/"status.csv").open("w",newline="") as status_file, (output/"samples.jsonl").open("w") as details:
        writer = csv.DictWriter(raw,fieldnames=fields);writer.writeheader()
        statuses = csv.writer(status_file)
        statuses.writerow(["size","method","resources","status","measured_samples","detail"])
        for size,method,count in configurations:
            config_deadline = min(deadline,monotonic()+config["maximum_seconds_per_configuration"])
            if monotonic() >= deadline:
                statuses.writerow([size,method,count,"not_attempted",0,"campaign budget reached"])
                status_file.flush();continue
            print(f"Running {method}, n={size}, resources={count}",flush=True)
            completed = 0;state = "completed";reason = ""
            for run in range(-config["warmups"],config["measured_repetitions"]):
                remaining = config_deadline-monotonic()
                if remaining <= 0:
                    state="timeout";reason="configuration/campaign time budget reached";break
                label = f"{method}_{size}_r{count}_sample{run}"
                command = [sys.executable,"experiments/measure_sample.py","--method",method,
                           "--size",str(size),"--resources",str(count),
                           "--worker-memory-limit",str(config["maximum_worker_memory_bytes"]),
                           "--memory-interval",str(config["memory_sampling_interval_seconds"])]
                state,code,stdout = run_child(command,remaining,output/f"{label}.stdout.txt",output/f"{label}.stderr.txt")
                if state != "completed":
                    reason=f"child returncode={code}; see original stdout/stderr";break
                lines = [line.removeprefix("SAMPLE_JSON:") for line in stdout.splitlines() if line.startswith("SAMPLE_JSON:")]
                try:
                    if len(lines)!=1: raise ValueError("Expected exactly one sample")
                    sample = json.loads(lines[0])
                    if sample["end_to_end_seconds"]<=0: raise ValueError("Invalid elapsed time")
                    if size in digests and sample["result_sha256"]!=digests[size]:
                        raise ValueError("Full-result SHA-256 differs across methods")
                    digests[size]=sample["result_sha256"]
                except (ValueError,KeyError) as error:
                    state="invalid_sample";reason=str(error);break
                sample["warmup"] = run<0;sample["repetition"] = run+1
                details.write(json.dumps(sample)+"\n");details.flush()
                if run>=0:
                    row={key:sample[key] for key in fields if key!="sampled_max_process_tree_rss_bytes"}
                    row["sampled_max_process_tree_rss_bytes"] = sample["memory"]["sampled_max_process_tree_rss_bytes"]
                    writer.writerow(row);raw.flush();completed+=1
            statuses.writerow([size,method,count,state,completed,reason]);status_file.flush()
    print(f"Saved original observations and resource details to {output}")

if __name__ == "__main__":
    main()
