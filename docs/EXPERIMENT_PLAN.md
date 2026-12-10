# Assignment 4 - Distributed Matrix Multiplication

## Research objective

How does a distributed matrix multiplication implementation scale with worker
count on the available environment, and how do computation, data movement and
framework overhead affect its end-to-end runtime?

This plan follows Assignment 4 and the common experimental protocol in
BD_Individual_Assignments_2026_2027.pdf (pages 2, 3, 7 and 8).
No performance measurements have been collected for this assignment.

## Required scope

1. Implement multiplication using Dask Distributed, with explicit partitioning,
   worker placement and result collection.
2. Compare feasible common sizes against a validated basic sequential version
   and the shared-memory parallel version. Re-run all methods for this study;
   do not compare old kernel-only times directly with new end-to-end times.
3. Vary worker counts while keeping the total matrix size fixed (strong scaling).
4. Measure end-to-end time with a declared boundary and named memory metrics.
   Report framework/component observations where measurable without inventing
   network measurements or adding overlapping timings as if disjoint.
5. Retain raw samples, environment/configuration, failures and analysis scripts,
   then produce an English research report and a final README with exact commands.

## Single-machine limitation

All planned workers are separate processes on ONE physical computer. A worker
is not a physical node. Scheduler, client and possible worker supervision
processes must be counted separately from computation workers.

The assignment permits local multi-worker execution only if the instructor
allows it. That confirmation is currently pending. Preparation may proceed,
but local performance campaigns must not be presented as satisfying an approved
multi-machine experiment. The results cannot demonstrate inter-machine network
performance or combined memory capacity across physical machines.

## Implementations and reuse

- Basic sequential: adapt the explicit i-j-k C implementation from Assignment 1,
  c/matrix_multiplication.c, commit
  1a2159087a506d75eb2ea792fd082bee57d9dbe0.
- Parallel: adapt the row-parallel OpenMP i-k-j kernel from Assignment 3,
  c/matrix_parallel.c, commit d781086441bb4cdcd25629141e4caf5fe3ed457a.
- Distributed: partition A into contiguous row blocks, distribute those blocks,
  make B available to the computation workers, compute disjoint output blocks
  and gather/assemble the complete result on the client in original row order.
  Plan to reuse an explicit C i-k-j kernel per worker rather than replace
  student multiplication code with an optimised matrix-library call.

The original assignments will not be modified. Exact reused files and adapted
kernel versions will be identified when implemented. The sequential i-j-k and
parallel/distributed i-k-j algorithms differ in memory access order; that
prevents attributing all observed differences solely to the framework.
Use the same numeric type, logical inputs and storage representation wherever
possible and document copies/serialisation required by distribution.

## Inputs, correctness and resources

The initial configuration is config/experiment.json. Use int32 inputs in [0,10],
Python random.Random(42), reset per size, generating A followed by B. Record
hashes and enforce overflow bounds. Check known-answer, identity, zero and odd
sizes against an independent reference, then compare complete outputs across
methods. A checksum alone is not a full correctness proof.

Initial sizes: 100, 250, 500, 1000; workers: 1, 2, 4, 8, one thread per worker.
Test OpenMP with 1, 2, 4, 8 threads. Record actual resources and disable hidden
library threading. These initial limits must be validated against current
hardware before the campaign. No weak-scaling or SIMD extension is planned.

Use two excluded warmups and five measured repetitions, a monotonic timer,
median and IQR. Retain every raw sample. Declare budgets before large runs:
60 seconds per configuration, 600 seconds per campaign, 256 MiB for logical
matrix-element storage and a configured 512 MiB limit per Dask worker. The
worker limit is a framework setting, not proof of an enforced OS hard limit.

Distinguish logical matrix storage, replicated arrays and process memory.
Plan to sample worker resident memory with a named tool and sampling interval;
label sampled maxima honestly rather than call them exact lifetime peaks.
Document client/scheduler exclusions and measurement limitations. Report the
largest attempted and largest completed sizes separately, including failures.

## Timing and communication

Before implementation, define a common application boundary from loading shared
inputs to having the complete output available on the client. Include method
setup, distribution and collection for the primary end-to-end comparison.
Record cold framework startup separately where relevant; label any warm-cluster
measurement explicitly rather than mixing it with cold application time.
Generate inputs and perform reference validation outside performance timing.

Where supported, record setup, scatter, task execution and gather observations.
Worker compute durations can overlap and are not additive with client wall
time. Distinguish logical payload bytes from measured transport bytes. Local
loopback traffic does not establish physical-network transfer cost. State
explicitly when communication cannot be isolated.

## Reproducibility and delivery

Save source, dependency versions, compiler flags, exact settings, raw CSV data,
analysis scripts and plots. Write the report in English using the structure
on page 8. The student creates/pushes commits after each reviewed stage.
The README will be completed after implementation and analysis.

Dask framework reference:
https://distributed.dask.org/en/stable/api.html

AI assistance: Codex assisted with the initial experiment plan, configuration
and environment-inspection script. This disclosure will be updated as work
progresses. Generated prose is not experimental evidence.
