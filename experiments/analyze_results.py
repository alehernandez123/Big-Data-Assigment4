"""Validate one campaign and reproduce tables/plots without running benchmarks.

Usage: python experiments/analyze_results.py --run results/runs/TIMESTAMP
Incomplete configurations are reported explicitly and excluded from aggregates.
"""
import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
import re
import statistics

ROOT = Path(__file__).resolve().parents[1]
METHODS = ("basic", "parallel", "distributed")
TIMES = ("end_to_end_seconds", "input_load_seconds", "setup_seconds", "execution_seconds")


def describe(values):
    if len(values) < 2:
        raise ValueError("At least two samples are required for quartiles")
    if any(not math.isfinite(float(value)) for value in values):
        raise ValueError("Non-finite statistical input")
    q1, _, q3 = statistics.quantiles(values, n=4, method="inclusive")
    return {"median": statistics.median(values), "q1": q1, "q3": q3,
            "iqr": q3-q1, "minimum": min(values), "maximum": max(values)}


def identity(row):
    return int(row["size"]), row["method"], int(row["requested_resources"])


def write_csv(path, rows, fields):
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def load_campaign(folder):
    metadata = json.loads((folder/"metadata.json").read_text())
    config = metadata["config"]
    pairs = [("basic",1)] + [("parallel",t) for t in config["parallel_thread_counts"]] + [
        ("distributed",w) for w in config["worker_counts"]]
    expected = {(n,m,p) for n in config["matrix_sizes"] for m,p in pairs}
    repetitions = config["measured_repetitions"]
    if repetitions < 2:
        raise ValueError("At least two declared repetitions are required")
    statuses = {}
    for row in csv.DictReader((folder/"status.csv").open()):
        key = (int(row["size"]),row["method"],int(row["resources"]))
        if key not in expected or key in statuses:
            raise ValueError("Unexpected or duplicate status record")
        statuses[key] = row
    details = {}
    for line in (folder/"samples.jsonl").read_text().splitlines():
        if not line.strip():
            continue
        sample = json.loads(line)
        if sample["warmup"]:
            continue
        key = (*identity(sample),int(sample["repetition"]))
        if key in details:
            raise ValueError("Duplicate detailed sample")
        details[key] = sample
    groups = {}
    digests = {}
    seen = set()
    for row in csv.DictReader((folder/"raw.csv").open()):
        key = identity(row)
        repetition = int(row["repetition"])
        sample_key = (*key,repetition)
        if key not in expected or sample_key in seen or not 1<=repetition<=repetitions:
            raise ValueError("Unexpected or duplicate raw sample")
        seen.add(sample_key)
        if sample_key not in details:
            raise ValueError("Raw sample lacks detailed resource observations")
        sample = details[sample_key]
        if sample["numeric_type"] != "int32" or row["numeric_type"] != "int32":
            raise ValueError("Numeric type mismatch")
        if row["timing_mode"] != config["timing_mode"] or sample["timing_mode"] != config["timing_mode"]:
            raise ValueError("Mixed timing boundaries")
        for field in TIMES:
            value = float(row[field])
            if not math.isfinite(value) or value<0 or (field==TIMES[0] and value==0):
                raise ValueError("Invalid elapsed time")
            if value != sample[field]:
                raise ValueError("Raw and detailed elapsed observations differ")
        if sum(sample[field] for field in TIMES[1:]) > sample[TIMES[0]]+1e-6:
            raise ValueError("Client phases exceed the end-to-end boundary")
        n,method,p = key
        expected_workers = p if method=="distributed" else 0
        expected_threads = p if method=="parallel" else 1
        for field, value in (("physical_machines",1),("actual_workers",expected_workers),
                             ("actual_threads",expected_threads),("logical_matrix_storage_bytes",12*n*n)):
            if int(row[field])!=value or sample[field]!=value:
                raise ValueError("Inconsistent actual resources or matrix storage")
        digest = row["result_sha256"]
        if not re.fullmatch("[0-9a-f]{64}",digest) or digest!=sample["result_sha256"]:
            raise ValueError("Invalid output fingerprint")
        if n in digests and digests[n]!=digest:
            raise ValueError("Results differ across methods for the same size")
        digests[n]=digest
        if int(row["checksum"])!=sample["checksum"]:
            raise ValueError("Checksum mismatch between raw and detailed records")
        memory = sample["memory"]
        if (int(row["sampled_max_process_tree_rss_bytes"])!=memory["sampled_max_process_tree_rss_bytes"]
                or memory["sampled_max_process_tree_rss_bytes"]<=0 or memory["sample_count"]<1):
            raise ValueError("Invalid RSS observations")
        groups.setdefault(key,[]).append(sample)
    if set(details)!=seen:
        raise ValueError("Detailed measured samples and raw CSV disagree")
    complete = {}
    status_rows = []
    for key in sorted(expected):
        samples = groups.get(key,[])
        row = statuses.get(key)
        state = row["status"] if row else "missing_status"
        if row and int(row["measured_samples"])!=len(samples):
            raise ValueError("Status sample count disagrees with raw CSV")
        if state=="completed":
            if sorted(s["repetition"] for s in samples)!=list(range(1,repetitions+1)):
                raise ValueError("A completed configuration lacks its full repetitions")
            complete[key]=samples
        status_rows.append({"size":key[0],"method":key[1],"resources":key[2],"status":state,
                            "measured_samples":len(samples),"included_in_summary":state=="completed",
                            "detail":row["detail"] if row else "No final status recorded; campaign may have been interrupted"})
    return metadata,complete,status_rows,groups


def summarize(groups):
    rows = []
    for (n,method,p), samples in sorted(groups.items()):
        row = {"size":n,"method":method,"resources":p,"repetitions":len(samples),
               "physical_machines":1,"logical_matrix_storage_bytes":12*n*n}
        for field in TIMES:
            stats = describe([s[field] for s in samples])
            for statistic,value in stats.items():
                row[f"{field}_{statistic}"]=value
        rss = describe([s["memory"]["sampled_max_process_tree_rss_bytes"] for s in samples])
        for statistic,value in rss.items():
            row[f"tree_sampled_max_rss_bytes_{statistic}"]=value
        row["rss_observation_errors"] = sum(s["memory"]["observation_errors"] for s in samples)
        row["max_observed_process_count"] = max(s["memory"]["observed_process_count"] for s in samples)
        row["basic_relative_speedup"] = None
        row["within_method_speedup"] = None
        row["within_method_efficiency"] = None
        rows.append(row)
    index = {(r["size"],r["method"],r["resources"]):r for r in rows}
    for row in rows:
        n,method,p = row["size"],row["method"],row["resources"]
        own = row["end_to_end_seconds_median"]
        basic = index.get((n,"basic",1))
        same = index.get((n,method,1))
        if basic:
            row["basic_relative_speedup"] = basic["end_to_end_seconds_median"]/own
        if same:
            row["within_method_speedup"] = same["end_to_end_seconds_median"]/own
            row["within_method_efficiency"] = row["within_method_speedup"]/p
    return rows


def resource_tables(groups):
    processes = []
    phases = []
    for (n,method,p),samples in sorted(groups.items()):
        diagnostics = {}
        for sample in samples:
            memory = sample["memory"]
            for process in memory["processes"]:
                processes.append({"size":n,"method":method,"resources":p,
                                  "repetition":sample["repetition"],**process,
                                  "rss_observation_errors":memory["observation_errors"],
                                  "requested_sampling_interval_seconds":memory["requested_interval_seconds"]})
            for name,value in sample.get("distributed_details",{}).get("phases",{}).items():
                diagnostics.setdefault(name,[]).append(value)
            tasks = sample.get("distributed_details",{}).get("worker_tasks",[])
            if tasks:
                diagnostics.setdefault("maximum_worker_task_seconds_nonadditive",[]).append(max(t["task_seconds"] for t in tasks))
            counters = sample.get("worker_transfer_counter_deltas",{})
            if counters:
                diagnostics.setdefault("worker_get_data_accounted_task_bytes_not_wire_bytes",[]).append(
                    sum(c["outgoing_task_bytes_total"] for c in counters.values()))
            for name in ("logical_input_payload_bytes","logical_result_payload_bytes"):
                if name in sample.get("distributed_details",{}):
                    diagnostics.setdefault(name,[]).append(sample["distributed_details"][name])
        for name,values in sorted(diagnostics.items()):
            stats = describe(values)
            phases.append({"size":n,"method":method,"resources":p,"metric":name,
                           "samples":len(values),**stats})
    return processes,phases


def plot_results(rows, output, synthetic=False):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.size":10,"axes.grid":True,"grid.alpha":.25})
    banner = "SYNTHETIC TEST DATA - NOT EXPERIMENTAL RESULTS" if synthetic else ""
    def save(fig,name):
        if banner:
            fig.suptitle(banner,color="darkred",fontsize=11)
        fig.tight_layout(rect=(0,0,1,.95) if banner else (0,0,1,1))
        fig.savefig(output/name,dpi=180)
        plt.close(fig)
    for field,ylabel,name in (("end_to_end_seconds","Elapsed time (s), median and IQR","end_to_end.png"),
                              ("tree_sampled_max_rss_bytes","Tree RSS (MiB), median of sampled maxima","memory.png")):
        fig,axes = plt.subplots(1,3,figsize=(13,4.5),sharey=True)
        for ax,method in zip(axes,METHODS):
            resources = sorted({r["resources"] for r in rows if r["method"]==method})
            for p in resources:
                data = sorted((r for r in rows if r["method"]==method and r["resources"]==p),key=lambda r:r["size"])
                divisor = 2**20 if field.startswith("tree_") else 1
                median = [r[f"{field}_median"]/divisor for r in data]
                lower = [(r[f"{field}_median"]-r[f"{field}_q1"])/divisor for r in data]
                upper = [(r[f"{field}_q3"]-r[f"{field}_median"])/divisor for r in data]
                ax.errorbar([r["size"] for r in data],median,yerr=[lower,upper],marker="o",capsize=3,label=(f"threads={p}" if method=="parallel" else f"workers={p}" if method=="distributed" else "one process"))
            ax.set(title=method.capitalize(),xlabel="Matrix side length n",ylabel=ylabel)
            if field=="end_to_end_seconds": ax.set_yscale("log")
            if resources: ax.legend(fontsize=8)
            else: ax.text(.5,.5,"No complete configurations",ha="center",transform=ax.transAxes)
        save(fig,name)
    fig,axes = plt.subplots(1,2,figsize=(11,4.5))
    for ax,method in zip(axes,("parallel","distributed")):
        for n in sorted({r["size"] for r in rows if r["method"]==method}):
            data = sorted((r for r in rows if r["size"]==n and r["method"]==method and
                           r["within_method_speedup"] is not None),key=lambda r:r["resources"])
            if data:
                ax.plot([r["resources"] for r in data],[r["within_method_speedup"] for r in data],marker="o",label=f"n={n}")
        values = sorted({r["resources"] for r in rows if r["method"]==method})
        if values:
            ax.plot(values,values,"k--",label="Ideal S=p")
            ax.set_xticks(values)
            ax.legend(fontsize=8)
        ax.set(title=f"{method.capitalize()}: same-method baseline",xlabel="Threads" if method=="parallel" else "Worker processes",ylabel="T(1) / T(p), cold-setup end-to-end")
    save(fig,"strong_scaling.png")
    largest = max((r["size"] for r in rows),default=None)
    data = [r for r in rows if r["size"]==largest]
    fig,ax = plt.subplots(figsize=(11,5))
    for offset,field,label in ((-.27,"input_load_seconds","Input loading"),(0,"setup_seconds","Method setup"),(.27,"execution_seconds","Execution/collection")):
        ax.bar([i+offset for i in range(len(data))],[r[f"{field}_median"] for r in data],width=.25,label=label)
    ax.set_xticks(range(len(data)),[f"{r['method']}\n{r['resources']}" for r in data])
    ax.set(title=f"Separate client phase medians, n={largest}",ylabel="Wall time (s)",xlabel="Method and resources; medians are not an additive decomposition")
    if data: ax.legend(fontsize=8)
    save(fig,"phase_times.png")


def analyze(folder, output, plots=True):
    folder = Path(folder)
    output = Path(output)
    metadata,groups,statuses,all_groups = load_campaign(folder)
    rows = summarize(groups)
    processes,phases = resource_tables(groups)
    output.mkdir(parents=True,exist_ok=True)
    fields = list(rows[0]) if rows else ["size","method","resources","repetitions","end_to_end_seconds_median"]
    write_csv(output/"summary.csv",rows,fields)
    write_csv(output/"configuration_status.csv",statuses,list(statuses[0]))
    write_csv(output/"process_memory.csv",processes,list(processes[0]) if processes else ["size","method","resources","repetition","pid","role","sampled_max_rss_bytes"])
    write_csv(output/"distributed_diagnostics.csv",phases,list(phases[0]) if phases else ["size","method","resources","metric","samples","median","iqr"])
    synthetic = metadata.get("data_kind")=="synthetic_test_fixture"
    if plots:
        plot_results(rows,output,synthetic)
    completed_sizes = [r["size"] for r in rows]
    attempted_sizes = [r["size"] for r in statuses if r["status"] not in ("not_attempted","missing_status") or r["measured_samples"]>0]
    excluded = sum(len(samples) for key,samples in all_groups.items() if key not in groups)
    permission = metadata["config"]["local_execution_instructor_permission"]
    lines = ["# Assignment 4 analysis", "",
             "SYNTHETIC TEST FIXTURE - NOT EXPERIMENTAL EVIDENCE" if synthetic else "Analysis of recorded program observations.", "",
             f"Source directory: `{folder}`.",
             f"Instructor permission recorded for this campaign: `{permission}`.",
             f"Complete configurations: {len(rows)} / {len(statuses)}.",
             f"Measured samples in incomplete configurations, preserved but excluded from aggregates: {excluded}.",
             f"Largest attempted size: {max(attempted_sizes) if attempted_sizes else 'none recorded'}.",
             f"Largest size with at least one completed configuration: {max(completed_sizes) if completed_sizes else 'none'}.","",
             "Inspect configuration_status.csv for feasibility per method and resource count;",
             "a size completed by one method is not necessarily completed by every method.","",
             "## Metric definitions", "",
             f"Median and inclusive-interpolated IQR describe {metadata["config"]["measured_repetitions"]} declared repetitions.",
             "Raw times and detailed resource observations must agree. Timing boundaries,",
             "resource counts, repetition IDs and output fingerprints are validated.",
             "Warmups are excluded. Partial samples are retained in source files; no",
             "runtime is assigned to timeouts or failed/unattempted configurations.","",
             "basic_relative_speedup = basic sequential median / method median.",
             "within_method_speedup = same-method one-resource median / current median.",
             "within_method_efficiency = within_method_speedup / resource count.",
             "Missing baselines yield empty ratios, never zero or an invented value.",
             "Basic i-j-k and other i-k-j algorithms differ; cross-method ratios cannot",
             "isolate framework cost. Dask scaling uses worker processes, not machines.","",
             "## Memory and communication limitations", "",
             "RSS values are sampled maxima, not exact lifetime peaks. Process-tree RSS",
             "may double-count shared pages. Per-worker observations are available in",
             "process_memory.csv; each trial has fresh PIDs and they are not pooled as",
             "the same persistent worker. RSS observation errors remain in summary.csv.",
             "Logical matrix storage excludes framework and replication costs.","",
             "Worker task times overlap client phases. Do not sum them with end-to-end",
             "or phase timings. Phase medians are separate summaries, not an additive",
             "breakdown. Logical payload bytes and Dask-accounted get_data task bytes",
             "are not total wire traffic. Physical-network costs cannot be established",
             "on one computer. See docs/MEASUREMENT_PROTOCOL.md for exact boundaries.","",
             "IQR is not a confidence interval. Ratios have no propagated uncertainty.",
             "No claim of a hardware bottleneck follows from timing alone.","",
             "AI assistance: Codex helped implement and test the analysis scripts."]
    (output/"ANALYSIS_NOTES.md").write_text("\n".join(lines)+"\n",encoding="utf-8")
    provenance = {"source_directory":str(folder),"data_kind":metadata.get("data_kind","recorded_campaign"),
                  "input_sha256":{name:hashlib.sha256((folder/name).read_bytes()).hexdigest()
                                  for name in ("metadata.json","raw.csv","status.csv","samples.jsonl")},
                  "analysis_script_sha256":hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  "quartiles":"inclusive", "complete_configurations":len(rows)}
    if plots:
        import matplotlib
        provenance["matplotlib_version"] = matplotlib.__version__
    (output/"provenance.json").write_text(json.dumps(provenance,indent=2)+"\n")
    return rows,statuses


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run",type=Path,required=True)
    parser.add_argument("--tables-only",action="store_true")
    args = parser.parse_args()
    folder = args.run.resolve()
    rows,statuses = analyze(folder,folder/"analysis",plots=not args.tables_only)
    print(f"Analyzed {len(rows)} complete configurations; preserved {len(statuses)} status records")

if __name__=="__main__":
    main()
