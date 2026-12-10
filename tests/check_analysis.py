"""Synthetic unit/integration fixtures. These numbers are NOT benchmark results."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"experiments"))
from analyze_results import analyze, describe


def make_fixture(folder, partial=False, missing_baseline=False):
    folder.mkdir(parents=True,exist_ok=True)
    config = {"matrix_sizes":[7,9],"parallel_thread_counts":[1,2],"worker_counts":[1,2],
              "measured_repetitions":5,"warmups":2,
              "timing_mode":"cold_method_setup_to_collected_result",
              "local_execution_instructor_permission":"pending"}
    metadata = {"config":config,"data_kind":"synthetic_test_fixture"}
    (folder/"metadata.json").write_text(json.dumps(metadata))
    statuses=[];raw=[];details=[]
    for n in config["matrix_sizes"]:
        for method,p in (("basic",1),("parallel",1),("parallel",2),("distributed",1),("distributed",2)):
            count=5;state="completed"
            if partial and (n,method,p)==(9,"distributed",2):
                count=2;state="timeout"
            if missing_baseline and (n,method,p)==(9,"distributed",1):
                count=0;state="not_attempted"
            statuses.append({"size":n,"method":method,"resources":p,"status":state,
                             "measured_samples":count,"detail":"synthetic fixture only"})
            base={"basic":8,"parallel":4,"distributed":6}[method]/p
            for repetition in range(1,count+1):
                elapsed=base*(.25+.25*repetition)
                workers=p if method=="distributed" else 0
                processes=[{"pid":100,"created_at_epoch_seconds":1,
                            "role":"client_scheduler_and_supervisors" if workers else "client",
                            "sampled_max_rss_bytes":50*2**20}]
                for worker in range(workers):
                    processes.append({"pid":200+worker,"created_at_epoch_seconds":1,
                                      "role":"computation_worker","sampled_max_rss_bytes":20*2**20})
                sample={"method":method,"size":n,"requested_resources":p,
                        "actual_threads":p if method=="parallel" else 1,
                        "actual_workers":workers,"physical_machines":1,
                        "timing_mode":config["timing_mode"],"repetition":repetition,
                        "end_to_end_seconds":elapsed,"input_load_seconds":elapsed*.05,
                        "setup_seconds":elapsed*.35,"execution_seconds":elapsed*.6,
                        "checksum":n,"result_sha256":hashlib.sha256(str(n).encode()).hexdigest(),
                        "numeric_type":"int32","logical_matrix_storage_bytes":12*n*n,
                        "warmup":False,
                        "memory":{"sampled_max_process_tree_rss_bytes":sum(x["sampled_max_rss_bytes"] for x in processes),
                                  "sample_count":3,"observation_errors":0,"observed_process_count":len(processes),
                                  "requested_interval_seconds":.01,"processes":processes},
                        "distributed_details":{},"worker_transfer_counter_deltas":{}}
                if workers:
                    sample["distributed_details"]={"phases":{"broadcast_api_seconds":elapsed*.1},
                        "worker_tasks":[{"task_seconds":elapsed*.2} for _ in range(workers)],
                        "logical_input_payload_bytes":4*n*n*(1+p),"logical_result_payload_bytes":4*n*n}
                    sample["worker_transfer_counter_deltas"]={str(w):{"outgoing_task_bytes_total":4*n*n}
                                                               for w in range(workers)}
                details.append(sample)
                row={k:v for k,v in sample.items() if k not in ("memory","distributed_details","worker_transfer_counter_deltas","warmup")}
                row["sampled_max_process_tree_rss_bytes"]=sample["memory"]["sampled_max_process_tree_rss_bytes"]
                raw.append(row)
            if count:
                for warmup in (-1,0):
                    excluded=dict(details[-1]);excluded.update(warmup=True,repetition=warmup,end_to_end_seconds=9999)
                    details.append(excluded)
    (folder/"samples.jsonl").write_text("\n".join(json.dumps(s) for s in details)+"\n")
    for name,rows in (("raw.csv",raw),("status.csv",statuses)):
        with (folder/name).open("w",newline="") as output:
            writer=csv.DictWriter(output,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)


def change_csv(folder, field, value):
    path=folder/"raw.csv"
    with path.open() as source:
        reader=csv.DictReader(source);fields=reader.fieldnames;rows=list(reader)
    rows[0][field]=value
    with path.open("w",newline="") as output:
        writer=csv.DictWriter(output,fieldnames=fields);writer.writeheader();writer.writerows(rows)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--preview-dir",type=Path)
    options=parser.parse_args()
    checks=[]
    stats=describe([1,2,3,4,5])
    assert stats["median"]==3 and stats["iqr"]==2 and stats["q1"]==2 and stats["q3"]==4
    checks.append("known median and inclusive quartiles")
    with tempfile.TemporaryDirectory() as directory:
        base=Path(directory)
        folder=base/"complete";make_fixture(folder)
        rows,statuses=analyze(folder,folder/"analysis")
        assert len(rows)==10 and len(statuses)==10
        index={(r["size"],r["method"],r["resources"]):r for r in rows}
        assert index[7,"basic",1]["end_to_end_seconds_median"]==8
        assert index[7,"basic",1]["end_to_end_seconds_iqr"]==4
        assert index[7,"distributed",2]["within_method_speedup"]==2
        assert index[7,"distributed",2]["within_method_efficiency"]==1
        assert abs(index[7,"distributed",2]["basic_relative_speedup"]-8/3)<1e-12
        checks.extend(["complete configuration and sample validation","separate basic-relative and same-method ratios","warmups excluded from all aggregates"])
        from PIL import Image
        for name in ("end_to_end.png","memory.png","strong_scaling.png","phase_times.png"):
            with Image.open(folder/"analysis"/name) as image:
                assert image.width>1000 and image.height>500
            if options.preview_dir:
                options.preview_dir.mkdir(parents=True,exist_ok=True)
                shutil.copyfile(folder/"analysis"/name,options.preview_dir/name)
        assert "SYNTHETIC TEST FIXTURE" in (folder/"analysis/ANALYSIS_NOTES.md").read_text()
        checks.append("four watermarked fixture plots and reproducibility outputs generated")
        partial=base/"partial";make_fixture(partial,partial=True)
        rows,statuses=analyze(partial,partial/"analysis",plots=False)
        assert len(rows)==9
        assert any(s["status"]=="timeout" and s["measured_samples"]==2 and not s["included_in_summary"] for s in statuses)
        checks.append("partial timeout samples retained and excluded with explanation")
        missing=base/"missing";make_fixture(missing,missing_baseline=True)
        rows,_=analyze(missing,missing/"analysis",plots=False)
        candidate=next(r for r in rows if (r["size"],r["method"],r["resources"])==(9,"distributed",2))
        assert candidate["within_method_speedup"] is None and candidate["within_method_efficiency"] is None
        checks.append("missing baseline yields empty ratios instead of fabricated values")
        mutations=[("physical_machines",2),("end_to_end_seconds","nan"),
                   ("timing_mode","kernel_only"),("repetition",2),
                   ("result_sha256","0"*64),("setup_seconds",999),
                   ("sampled_max_process_tree_rss_bytes",0)]
        for i,(field,value) in enumerate(mutations):
            bad=base/f"bad_{i}";make_fixture(bad);change_csv(bad,field,value)
            try:
                analyze(bad,bad/"analysis",plots=False)
            except ValueError:
                checks.append(f"rejected inconsistent {field}")
            else:
                raise AssertionError(f"Invalid {field} was accepted")
    report={"purpose":"Analysis software validation with synthetic temporary fixtures only; no performance results",
            "data_kind":"synthetic_test_fixture","checks_passed":len(checks),"checks":checks,
            "source_sha256":{str(path.relative_to(ROOT)):hashlib.sha256(path.read_bytes()).hexdigest()
                             for path in [ROOT/"experiments/analyze_results.py",Path(__file__).resolve()]}}
    output=ROOT/"results/validation/analysis_checks.json"
    output.write_text(json.dumps(report,indent=2)+"\n")
    print(f"PASS: {len(checks)} analysis checks; four synthetic previews validated; no campaign executed")

if __name__=="__main__":
    main()
