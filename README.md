# Big Data - Assignment 4

## Distributed Matrix Multiplication on a Single Computer

This project investigates how worker count affects a Dask Distributed matrix
multiplication, considering computation, data movement, framework setup and
memory. It compares a basic sequential C implementation, a shared-memory
OpenMP implementation and a row-partitioned Dask implementation using explicit
student-written C kernels.

**Research question:** At a fixed matrix size, how does increasing worker count
affect end-to-end runtime and resource use in the available local environment?

**Project repository:** [Big-Data-Assigment4](https://github.com/alehernandez123/Big-Data-Assigment4)

**Status:** implementation, validation, measurements and analysis are complete.
The English PDF research report will be added separately.

## Execution scope

All workers run as separate processes on **one physical computer**, communicating
through local TCP loopback. A worker is not a physical node. The client also
hosts the scheduler and nanny supervision objects; computation workers and any
additional helper processes are accounted for separately.

The student explicitly selected this local execution. Instructor acceptance
of the assignment's local-execution option remains **not confirmed**, recorded
as pending in the configuration and metadata. The student's selection is not
presented as instructor approval. Results demonstrate local framework/process
behaviour, not inter-machine network performance or combined memory capacity
across physical computers.

## Main findings

The completed campaign contains **36 configurations, 180 measured samples and
72 excluded warmup trials**. No configuration failed, timed out or remained
unattempted. The largest attempted and completed planned size was n=1000 for
all methods and resource configurations.

Median end-to-end times, in **seconds**:

| n | Basic sequential | OpenMP, 8 threads | Dask, 1 worker | Dask, 2 workers | Dask, 4 workers | Dask, 8 workers |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 0.017029 | 0.026958 | 1.246334 | 1.289576 | 1.489568 | 1.950681 |
| 250 | 0.052805 | 0.040945 | 1.259126 | 1.382804 | 1.499734 | 1.868756 |
| 500 | 0.186168 | 0.114757 | 1.369068 | 1.428467 | 1.752245 | 2.001109 |
| 1000 | 1.168896 | 0.413740 | 1.930843 | 1.850708 | 1.939665 | 2.314372 |

At n=1000, OpenMP with eight threads takes approximately 0.414 s, compared with
1.169 s for the basic sequential implementation. The ratio is 2.83, but includes
the different loop orders (basic i-j-k versus i-k-j), so it is not an isolated
threading effect. OpenMP's speedup relative to its own one-thread version is
approximately 1.67.

Dask is slower than the basic sequential baseline for every tested size and
worker count in this cold-setup study. At n=1000 its lowest observed median is
1.851 s with two workers. Eight workers take 2.314 s, compared with 1.931 s for
one worker: within-method speedup is approximately 0.83. The recorded setup
cost outweighs the compute gains within this timing boundary. These findings
do not establish the performance of a persistent warm cluster or other inputs.

See the [campaign findings](results/runs/20261210T164921535001Z/RESULTS.md)
for runtime variability, setup costs, per-worker memory and interpretation.

## Repository structure

```text
assignment4/
  native.py                       Input validation and ctypes C-kernel wrappers
  distributed.py                  Dask cluster, row placement and phase diagnostics
  resources.py                    Process-tree RSS sampler
c/
  matrix_kernels.c                 Basic i-j-k, OpenMP i-k-j and worker row kernels
config/
  experiment.json                  Sizes, resources, repetitions and budgets
docs/
  EXPERIMENT_PLAN.md               Initial plan and required scope
  IMPLEMENTATION.md                Source reuse, adaptations and worker placement
  MEASUREMENT_PROTOCOL.md          Exact timing, memory and communication definitions
  ANALYSIS_PROTOCOL.md             Statistics, integrity checks and plotting
tests/
  check_correctness.py             Independent full-output correctness checks
  check_measurement_harness.py     Small functional timing/RSS/timeout checks
  check_analysis.py                Explicitly synthetic analysis-software tests
experiments/
  inspect_environment.py           Current hardware and dependency inventory
  build_native.py                  GCC/OpenMP shared-library build
  measure_sample.py                One isolated cold-setup sample
  run_experiments.py               Input generation and complete campaign
  analyze_results.py               Campaign validation, tables and four figures
results/
  environment/                    Initial machine inventory
  validation/                     Correctness and software-validation evidence
  runs/20261210T164921535001Z/      Recorded campaign and reproducible analysis
requirements.txt                  Exact Python package versions
```

The local .venv, build binaries, generated inputs and Dask scratch directories
are ignored by Git. Raw samples, original output, statuses and analysis are
tracked. The many stdout/stderr files preserve every trial, including warmups.

## Requirements and recorded environment

The automation targets **Windows** and uses PowerShell/CIM to inspect hardware.
Commands below run in **PowerShell from the repository root**.

| Component | Recorded configuration |
|---|---|
| CPU | AMD Ryzen 7 6800HS with Radeon Graphics |
| Physical cores / logical processors | 8 / 16 |
| RAM | 16,387,997,696 bytes, approximately 15.26 GiB |
| OS | Windows 11 Home, version 10.0.22631 |
| Compiler | GCC 16.2.0, MSYS2 UCRT64, revision 6 |
| Python | 3.12.16 |
| Dask / Distributed | 2026.11.0 / 2026.11.0 |
| NumPy | 2.3.5 |
| psutil | 7.2.2 |
| Matplotlib | 3.11.2 |

Install Python 3.12 and GCC with its matching OpenMP runtime. Make the compiler
and runtime DLLs available on PATH. If `python` is unavailable as a command,
replace it with the full path to your installed Python interpreter.
For MSYS2 UCRT64, the matching OpenMP library package is
`mingw-w64-ucrt-x86_64-libgomp`.

Create an isolated environment and install the recorded dependencies:

```powershell
python -m venv .venv
./.venv/Scripts/python.exe -m pip install -r requirements.txt
./.venv/Scripts/python.exe -m pip check
```

NumPy provides contiguous int32 storage, not the multiplication implementation.
The required arithmetic is performed by explicit C loops. Dask provides worker
processes, scheduling and scatter/gather. Docker and a Java installation are
not required by this implementation.

## Build and validate

```powershell
./.venv/Scripts/python.exe experiments/build_native.py
./.venv/Scripts/python.exe tests/check_correctness.py
./.venv/Scripts/python.exe tests/check_measurement_harness.py
./.venv/Scripts/python.exe tests/check_analysis.py
```

The shared C library uses identical compiler settings for all kernels:

```text
-O2 -Wall -Wextra -Werror -fopenmp -shared
```

The build script records the command, compiler version and C source hash under
build/. The campaign also snapshots that information in metadata.json.

Correctness testing passed **56 complete-output comparisons and four invalid
input checks**. Cases include known answers, zero and identity matrices and
seeded random sizes 1, 7, 32 and 33. An independent Python i-j-k reference
checks every element. Worker PIDs, one-thread limits, row coverage and task
placement are checked as well.

Measurement-harness checks use tiny matrices and verify output hashes, per-worker
RSS observations and timeout cleanup. The 14 analysis checks use temporary
**synthetic fixtures**, with watermarked previews; those values are not study
measurements and are never pooled with the real campaign.

## Implementations and partitioning

- **Basic sequential:** explicit i-j-k multiplication, adapted from Assignment 1.
- **OpenMP:** i-k-j multiplication with static scheduling over output rows,
  adapted from Assignment 3. It records the actual native team size.
- **Dask:** single-thread i-k-j C kernels on separate worker processes.

All use 32-bit integers and contiguous row-major storage. Basic and other loop
orders differ, so cross-method comparisons cannot isolate framework overhead.

For p workers, worker i receives the A rows in
`[floor(i*n/p), floor((i+1)*n/p))`. B is scattered with broadcast enabled. The
framework can manage replicas and fetch a missing dependency as needed. Each
nonempty row-block task is pinned to its selected worker. It returns an output
block and its original row index; the client gathers and assembles the complete
matrix in order. Workers do not update a shared output allocation. A and B
remain read-only.

The implementation distinguishes configured and active workers. Empty row
assignments are skipped if workers exceed the number of rows; the campaign
uses n >= 100 and at most eight workers, so all configured workers are active.
Native/OpenMP/BLAS worker thread controls are set explicitly to prevent hidden
nested parallelism. No optional SIMD or weak-scaling extension is added.

## Inputs and experimental design

Configuration is stored in [config/experiment.json](config/experiment.json).

| Setting | Value |
|---|---|
| Matrix side lengths n | 100, 250, 500, 1000 |
| Dask computation workers | 1, 2, 4, 8 |
| Dask threads per worker | 1 |
| OpenMP threads | 1, 2, 4, 8 |
| Input generator | Python random.Random(42), reset per size; A then B |
| Input values / type | Integers in [0,10], int32 |
| Warmups / measured trials per configuration | 2 excluded / 5 retained |
| Configuration order | Shuffled with seed 2026 |
| Configuration / campaign execution limits | 60 s / 600 s |
| Logical matrix-storage budget | 256 MiB |
| Dask worker memory setting | 512 MiB per computation worker |
| Requested RSS sampling interval | 0.01 s |

The runner regenerates shared CSV input matrices under data/generated/ before
measuring. Hashes identify the exact files. Programs validate dimensions,
numeric type, range and the bound `100*n <= INT32_MAX`, so accepted inputs
cannot overflow the int32 result. Exact equality is used for correctness.

Strong scaling keeps the entire matrix size fixed while varying resources.
Thread counts and worker processes are distinct from physical machines.
Affinity is not explicitly pinned, and background load/CPU frequency are not
controlled. The Dask worker memory setting is a framework setting, not a
verified OS hard-memory cap.

## Reproduce the campaign

Inspect the plan without executing measurements:

```powershell
./.venv/Scripts/python.exe experiments/run_experiments.py --dry-run
```

Execute the locally selected study:

```powershell
./.venv/Scripts/python.exe experiments/run_experiments.py
```

The runner builds the library, rechecks correctness, records the current
hardware/packages, regenerates inputs and runs every configuration. Each
repetition starts a fresh Python process and, for Dask, a fresh local cluster.
Each invocation creates a new timestamped folder under results/runs/.
The committed campaign is not overwritten. Generation and preflight checks
precede the campaign execution budget.

Warmup trials also start fresh processes and clusters: they may warm OS caches
but do not preserve a cluster. This is a **cold method-setup** experiment,
not a measurement of persistent-cluster throughput.

## Timing and observable costs

The primary main-thread perf_counter boundary starts before CSV loading and
ends when the complete output is available in the client. It includes:

- CSV parsing, input validation and method/native-library initialisation;
- output allocation/initialisation and multiplication;
- for Dask, scheduler/worker startup, readiness checks, distribution,
  task scheduling, gathering and assembly.

Interpreter startup, Python imports, dataset generation, reference validation,
checksum/SHA-256, post-result diagnostics and cluster teardown are outside the
primary timer. The enclosing timeout includes child startup and teardown as
well, so it has a broader boundary than the measured time.

Every measured sample retains input-load, setup and execution wall durations.
Dask diagnostics also record client preparation, broadcast API, scatter/submit,
completion wait, gather/assembly and worker task durations. Worker task durations
include their validation/allocation wrapper and can overlap client phases.
**Do not add worker seconds to wall-time phases or interpret subtraction as
network time.** Separate phase medians need not sum to the median total.

## Memory and data-transfer metrics

psutil samples root and descendant process RSS. Records identify each process
and its role, including computation workers. The root hosts the client,
scheduler and nanny objects in Dask; extra helper processes, if observed, are
labelled separately. Sampling surrounds the elapsed timer with small boundary
overhead and excludes the external controller and cluster teardown.

Report separately:

1. Logical matrix-element storage: `12*n*n` bytes for A, B and C.
2. Sampled maximum RSS for each observed process/worker.
3. Maximum observed sum of process-tree RSS during a sampling pass.

Sampled maxima are not exact lifetime peaks. Sequentially sampling processes
is not perfectly simultaneous, shared pages may be counted more than once,
and tree RSS is not unique physical RAM. Framework and replicated-buffer
storage is additional to logical matrix storage.

At n=1000, logical matrix storage is 12,000,000 bytes. Median sampled maximum
tree RSS is about **68.28 MiB** for the basic baseline and **624.34 MiB** for
Dask with eight workers. No RSS observation errors occurred in the campaign.
[Per-process observations](results/runs/20261210T164921535001Z/analysis/process_memory.csv)
retain the worker-level evidence rather than treating fresh PIDs as a single
persistent worker across trials.

Logical payloads use `sizeof(A) + p*sizeof(B)` for input and `sizeof(C)` for
output. Framework outgoing get_data counters record managed task-size
accounting. Neither metric is total measured wire traffic: scatter coverage,
framing, serialisation and compression differ. Local loopback observations do
not establish inter-machine communication cost or physical-network bandwidth.

## Analyse the recorded campaign

Regenerate the committed tables and four figures without rerunning benchmarks:

```powershell
./.venv/Scripts/python.exe experiments/analyze_results.py --run results/runs/20261210T164921535001Z
```

For a new campaign, replace the path with its exact timestamped directory.
Use --tables-only to generate tables without figures. The analyser validates
raw CSV against detailed JSON records, repetition IDs, declared resources,
timing boundaries, completion statuses and full-result fingerprints.

Summary statistics use medians and inclusive-interpolated quartiles. IQR is
Q3-Q1 and is not a confidence interval. The ratios remain distinct:

```text
basic_relative_speedup = basic sequential median / method median
within_method_speedup = same-method one-resource median / current median
within_method_efficiency = within_method_speedup / resource count
```

Missing baselines yield empty ratios. Incomplete/failed configurations retain
their partial samples and statuses but are excluded explicitly from aggregates;
no time is invented for failures. All configurations completed in this campaign.
The largest tested size is not a claim of the computer's absolute capacity.

- [Raw measured samples](results/runs/20261210T164921535001Z/raw.csv)
- [Complete trial details, including warmups](results/runs/20261210T164921535001Z/samples.jsonl)
- [Completion statuses](results/runs/20261210T164921535001Z/status.csv)
- [Environment](results/runs/20261210T164921535001Z/environment.json)
- [Configuration, source/input hashes and build metadata](results/runs/20261210T164921535001Z/metadata.json)
- [Summary statistics](results/runs/20261210T164921535001Z/analysis/summary.csv)
- [Distribution/task/transfer diagnostics](results/runs/20261210T164921535001Z/analysis/distributed_diagnostics.csv)
- [Analysis definitions and exclusions](results/runs/20261210T164921535001Z/analysis/ANALYSIS_NOTES.md)

![End-to-end runtime, median and IQR](results/runs/20261210T164921535001Z/analysis/end_to_end.png)

![Within-method strong scaling](results/runs/20261210T164921535001Z/analysis/strong_scaling.png)

![Sampled maximum process-tree RSS](results/runs/20261210T164921535001Z/analysis/memory.png)

![Separate client phase medians](results/runs/20261210T164921535001Z/analysis/phase_times.png)

## Limitations

One campaign and five measured samples per configuration limit uncertainty
assessment. IQR is descriptive, and ratio plots have no propagated confidence
intervals. Short small-size tasks, unpinned affinity and uncontrolled background
load/frequency affect interpretation. Observed setup and memory costs do not
isolate individual cache, bandwidth, scheduling or network bottlenecks.

The study uses one physical machine and cold method setup. Results do not
establish multi-machine scaling, distributed memory capacity or warm-cluster
throughput. A slower distributed method is retained as valid evidence, not
removed or given a different timing boundary.

## Reused materials and AI assistance

The basic i-j-k loop derives from Assignment 1, c/matrix_multiplication.c,
commit `1a2159087a506d75eb2ea792fd082bee57d9dbe0`. Its original separately
allocated rows were adapted to contiguous int32 arrays for comparable storage.

The parallel i-k-j/static-row kernel derives from Assignment 3,
c/matrix_parallel.c, commit `d781086441bb4cdcd25629141e4caf5fe3ed457a`.
The optional explicit SIMD directive is excluded here. The worker row kernel
uses the same i-k-j arithmetic without an OpenMP parallel region. The previous
assignments were read only and were not modified.

Codex (OpenAI) assisted with planning, adapting C kernels, Python/Dask
implementation, correctness and measurement checks, campaign execution,
analysis, figures and documentation. Affected parts are the Assignment 4 code,
configuration, tooling, validation/analysis outputs and this README. Actual
benchmark values come from program execution; synthetic test fixtures are
explicitly separated and are not experimental evidence. The student reviews
and creates commits and remains responsible for understanding the code,
validating evidence/references and defending the conclusions.

Further details: [implementation](docs/IMPLEMENTATION.md),
[measurement protocol](docs/MEASUREMENT_PROTOCOL.md),
[analysis protocol](docs/ANALYSIS_PROTOCOL.md) and
[initial plan](docs/EXPERIMENT_PLAN.md).
