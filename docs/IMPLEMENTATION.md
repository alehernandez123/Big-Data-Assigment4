# Implementations and correctness checks

## Setup (Windows PowerShell, repository root)

```powershell
python -m venv .venv
./.venv/Scripts/python.exe -m pip install -r requirements.txt
./.venv/Scripts/python.exe experiments/build_native.py
./.venv/Scripts/python.exe tests/check_correctness.py
```

GCC and its matching OpenMP runtime DLLs must be available on PATH.
NumPy supplies int32 storage; it does not perform the required multiplication.
Dask Distributed supplies scheduling, worker processes, scatter, submit and
gather. psutil is reserved for the resource measurements in the next stage.

## Reused code and adaptations

The basic i-j-k C loops derive from Assignment 1 c/matrix_multiplication.c,
commit 1a2159087a506d75eb2ea792fd082bee57d9dbe0. The original implementation
used separately allocated rows; this assignment uses contiguous row-major
int32 arrays for comparable storage and Dask serialisation. That adaptation
means this is a revalidated basic baseline, not the original executable.

The parallel i-k-j loops and static row schedule derive from Assignment 3
c/matrix_parallel.c, commit d781086441bb4cdcd25629141e4caf5fe3ed457a.
The optional explicit SIMD directive is excluded. Automatic compiler
optimisation remains identical for all kernels in the common library.
The distributed worker kernel uses the same i-k-j operations without an
OpenMP parallel region. The originals have not been changed.

All kernels compile together with -O2 -Wall -Wextra -Werror -fopenmp -shared.
The build script retains exact compiler output/version, command and source
hash under build/. Input type, dimensionality, [0,10] values and the bound
100*n <= INT32_MAX are validated before calling C. Exact equality applies.

## Distributed partitioning and placement

The local cluster uses TCP over 127.0.0.1, separate worker processes and one
Dask thread per worker. The LocalCluster scheduler and nanny supervision objects run in the client
process; they are not extra computation workers or physical nodes. Any other
observed helper processes are accounted for separately. All processes run on
ONE physical computer. This is not a multi-machine cluster.

For p workers, worker i receives rows [floor(i*n/p),floor((i+1)*n/p)) of A.
B is scattered with broadcast enabled. The framework may manage/reduce replicas;
a missing local dependency can be fetched before its assigned task executes.
Each nonempty row block is pinned to one worker with allow_other_workers=False.
A worker executes the single-thread C row kernel and returns its output block
with its original row index. The client gathers and assembles blocks in row
order. Zero-row assignments are skipped if workers exceed the number of rows;
configured and active worker counts are recorded separately.

Workers only update their own output allocations. A and B are read-only.
Nested native/OpenMP/BLAS thread controls are set before spawning worker
processes. The OpenMP baseline runs in the client process and records the
actual native team count. Distributed data and task futures are released after
gather; local result arrays remain available to the caller.

## Current validation scope

The checker uses known-answer, zero, identity and seeded random matrices,
including 1, 7, 32 and 33. It compares all entries against independent Python
integer loops, checks row coverage and task placement, and verifies distinct
worker PIDs and one scheduler thread per worker. Invalid dtype, range and shape
are rejected. Validation output is stored in results/validation/correctness.json.

These are small correctness checks, not a local performance campaign or
instructor approval. The pending permission for local-only performance work
remains explicit. No benchmark results, scaling claims or network measurements
are produced in this step. End-to-end timing/resource collection will be added
and reviewed separately before large runs.

Framework API reference: https://distributed.dask.org/en/stable/api.html

AI assistance: Codex helped adapt the C kernels and write the Python wrappers,
Dask implementation, build script, correctness checks and this documentation.
