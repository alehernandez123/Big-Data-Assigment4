# Assignment 4 - Measurement Protocol

This protocol fixes timing and resource definitions before performance
campaigns. The student explicitly selected execution on one physical computer.
That selection is recorded as local_execution_user_requested=true. Instructor
permission remains pending and is NOT inferred or marked confirmed. Results
must be labelled single-machine local execution; compliance with the course's
local-execution condition still depends on the instructor's acceptance.
Small functional checks remain separate from performance/scaling evidence.

## Commands (Windows PowerShell, repository root)

```powershell
./.venv/Scripts/python.exe experiments/run_experiments.py --dry-run
./.venv/Scripts/python.exe tests/check_measurement_harness.py
```

For the explicitly selected single-machine campaign:

```powershell
./.venv/Scripts/python.exe experiments/run_experiments.py
```

The full runner builds the C library, rechecks correctness, records current
hardware/packages, generates shared CSV inputs and saves all source/input
hashes and compiler flags. A new results/runs/TIMESTAMP directory is created
for each campaign. No original campaign is overwritten.

## Design and common application boundary

Initial sizes are 100, 250, 500, 1000. At each fixed size compare:

- Basic sequential i-j-k: one process, one calculation thread.
- OpenMP i-k-j: 1, 2, 4, 8 actual native threads in one client process.
- Dask i-k-j: 1, 2, 4, 8 computation worker processes, one thread per worker,
  plus the client process hosting the local scheduler/nanny objects, on ONE machine.

Each configuration has two excluded warmup trials and five measured trials.
Every trial starts a fresh Python process, so the primary result is COLD METHOD
SETUP end-to-end time, not warm-cluster throughput. Warmup trials are also cold
method invocations: they can warm OS caches but do not retain a running cluster.
Configuration order is shuffled with seed 2026. Strong scaling holds n fixed
as worker count changes. No weak-scaling or SIMD experiment is added.

Use time.perf_counter in the sample's main thread. The boundary starts directly
before loading the input CSVs and ends once the complete result is available
in the client. Include input parsing, validation, native DLL initialisation,
output allocation/initialisation, computation and (for Dask) scheduler/worker
startup, worker readiness checks, distribution, scheduling and result assembly.
Python interpreter startup and imports, dataset generation, reference checking,
checksum/SHA-256, post-result diagnostics and cluster teardown are outside the
primary timer. Initial control/transfer snapshots are part of Dask setup.

The enclosing per-configuration timeout additionally includes all child-process
startup, imports, warmups, diagnostics and teardown. It is not the measured
application timer. Costs from different boundaries must not be mixed.

The basic i-j-k and other i-k-j loop orders differ. Array storage and arithmetic
are matched, but overall differences are not an isolated framework comparison.
Do not reuse Assignment 3 kernel-only timings as end-to-end baseline values.

## Observable phases and overlap

Every sample records client input-load, setup and execution wall durations.
For Dask, execution details include client preparation, broadcast API,
scatter/submit, completion wait and gather/assembly wall durations. Wait for
all submitted tasks before timing gather. Sending row blocks and task execution
can overlap; worker task durations therefore overlap client phases.

Each worker task records the duration of validation, output allocation and its
single-thread row-kernel wrapper. These are NOT pure C-kernel timings. Report
them as separate diagnostics; do not sum worker seconds with client phases or
subtract them from end-to-end time to invent network overhead. Minor wrapper,
future-release and bookkeeping costs may remain outside the named subphases
but inside the primary timer. No additive decomposition is claimed.

## Memory metric and process accounting

psutil samples root and descendant process RSS at a requested 0.01-second
interval. Sampling begins just before the primary timer and ends just after;
small boundary overhead is disclosed. Include root, worker and supervision
processes present during that window. Root includes the local scheduler and nanny supervision objects in Dask;
other nonworker children, if present, are labelled support processes. Worker PIDs are
matched to the scheduler's inventory to report each computation worker's
sampled maximum RSS. Actual sampling interval can be longer under load.

Report separately:

- Logical matrix-element storage: 12*n*n bytes for client A, B and C.
- Sampled maximum RSS per observed process, with worker roles and PIDs.
- Maximum observed sum of process-tree RSS during a sampling pass.

Sampled maxima are NOT exact lifetime peaks. Sequentially reading processes is
not a perfectly simultaneous snapshot; shared pages can be counted more than
once. Tree RSS is not unique physical RAM. It excludes the external campaign
controller, interpreter startup and cluster teardown. Sampling overhead is
present for all methods. Store observation errors and sampling counts.
Dask copies/replicates input and result buffers: logical matrix storage alone
is not the actual distributed footprint.

## Data movement

Record logical input payload as sizeof(A)+p*sizeof(B), and result payload as
sizeof(C). This is an array-volume model, not measured wire traffic.
Also record before/after differences of Dask's outgoing get_data task-size
counter and request count for each worker. In the installed framework these
count recorded task nbytes, not serialised network bytes. They do not cover all
client-to-worker scatter traffic, protocol framing or compression. Do not call
them total transmitted bytes or derive physical-network bandwidth from them.

All communication is local TCP loopback. Inter-machine network costs cannot
be isolated or demonstrated on this environment. Distribution/gather wall times
also include framework, serialisation and scheduling costs. Preserve these
limitations in results and report.

## Budgets, validation and raw evidence

Before large runs use the configured 256 MiB logical-matrix budget, 512 MiB
Dask worker setting, 60 seconds per full configuration and 600 seconds for the
campaign execution phase. Setup, generation and correctness checks precede the
campaign budget. The worker setting is not an OS hard-memory guarantee.
Only spawned sample processes and their descendants are terminated on timeout.

Preserve original stdout/stderr per trial, samples.jsonl (including excluded
warmups and full per-worker/process diagnostics), raw.csv (measured trials),
status.csv, environment.json and metadata.json. Every row identifies method,
size, numeric type, repetition, resources, timing boundary and memory metric.
Full-result hashes must agree across all implementations for a size. Hashes
supplement the independent full-output small correctness checks; they do not
replace those checks. Partial samples remain available if a configuration fails.

Report median, inclusive-quartile IQR, largest attempted/completed size and any
failure/timeout limits. The analysis stage will use end-to-end comparisons and
strong-scaling curves with explicit worker/process/physical-machine counts.
A slow distributed result is valid evidence; do not tune boundaries to hide
framework overhead. No performance conclusions are drawn from functional tests.

AI assistance: Codex helped implement and functionally validate this protocol,
timing/phase instrumentation, RSS sampler and isolated campaign runner.
