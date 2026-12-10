# Recorded single-machine campaign results

Campaign: 20261210T164921535001Z. These are actual program measurements,
separate from all synthetic analysis fixtures and small functional tests.

The student explicitly requested a single-computer execution. Instructor
permission remains recorded as pending; it is not inferred or marked
confirmed. These results study local framework/process behaviour, not
physical-machine network scaling or combined memory across computers.

## Completion and correctness

All 36 configurations completed: 180 measured samples and 72 excluded
warmup trials. No configuration failed, timed out or remained unattempted.
All actual worker/thread counts and full-result fingerprints agree with
the declared configurations and common logical inputs. The 56 independent
full-output correctness checks and four invalid-input checks passed before
measurement. Source hashes match the versions used for the campaign.
All recorded RSS observation error counts are zero.

## End-to-end comparisons

Values below are medians in seconds. Every trial includes fresh method
setup, CSV loading and complete result collection. Interpreter/import
startup, checksum and cluster teardown are outside the primary timer.

| n | Basic sequential | OpenMP, 8 threads | Dask, 1 worker | Dask, 2 workers | Dask, 4 workers | Dask, 8 workers |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 0.017029 | 0.026958 | 1.246334 | 1.289576 | 1.489568 | 1.950681 |
| 250 | 0.052805 | 0.040945 | 1.259126 | 1.382804 | 1.499734 | 1.868756 |
| 500 | 0.186168 | 0.114757 | 1.369068 | 1.428467 | 1.752245 | 2.001109 |
| 1000 | 1.168896 | 0.413740 | 1.930843 | 1.850708 | 1.939665 | 2.314372 |

## Largest tested size: n=1000

| Method | Resources | End-to-end median (s) | IQR (s) | Setup median (s) | Execution/collection median (s) | Median sampled tree RSS (MiB) |
|---|---:|---:|---:|---:|---:|---:|
| basic | 1 | 1.168896 | 0.064636 | 0.023198 | 0.839577 | 68.28 |
| parallel | 1 | 0.692335 | 0.135259 | 0.024100 | 0.370301 | 68.33 |
| parallel | 2 | 0.555906 | 0.005095 | 0.023573 | 0.204133 | 68.38 |
| parallel | 4 | 0.433207 | 0.017834 | 0.023732 | 0.097292 | 68.35 |
| parallel | 8 | 0.413740 | 0.016177 | 0.016386 | 0.078842 | 68.66 |
| distributed | 1 | 1.930843 | 0.005788 | 1.189080 | 0.433729 | 151.30 |
| distributed | 2 | 1.850708 | 0.040601 | 1.255695 | 0.262720 | 218.31 |
| distributed | 4 | 1.939665 | 0.015812 | 1.390694 | 0.233144 | 351.57 |
| distributed | 8 | 2.314372 | 0.150530 | 1.727773 | 0.251055 | 624.34 |

At n=1000, OpenMP with eight threads has an end-to-end ratio of about
2.83 versus the basic sequential implementation. This ratio includes the
i-j-k versus i-k-j loop-order difference and is not isolated thread speedup.
Relative to OpenMP with one thread, its same-method end-to-end speedup
is about 1.67.

Dask is slower than the basic sequential baseline for every tested size
and worker count in this cold-setup campaign. At n=1000, two workers
give the lowest observed Dask median (1.850708 s), versus 1.930843 s
with one worker; that approximately 1.04 ratio is small and must be
considered with the IQR and one-campaign limitation. Eight workers take
2.314372 s: same-method speedup about 0.83, i.e. slower than one worker.
For n=1000, setup medians rise from 1.189080 s at one worker to
1.727773 s at eight. The observed setup cost outweighs compute gains
within this primary boundary; no universal Dask performance claim follows.

## Worker RSS observations at n=1000

The statistic below is the median across trials of the largest sampled
worker RSS in that trial. It is not a simultaneous sum, a per-worker
persistent identity, or an exact lifetime peak. Raw per-process observations
are in samples.jsonl and analysis/process_memory.csv.

| Computation workers | Median of trial maximum worker RSS (MiB) |
|---:|---:|
| 1 | 75.90 |
| 2 | 72.55 |
| 4 | 69.77 |
| 8 | 69.31 |

The median maximum sampled process-tree RSS at n=1000 is about 68.3 MiB
for the basic baseline and 624.3 MiB for Dask with eight workers. Tree RSS
can double-count shared pages. Logical storage of A, B and C alone is
12000000 bytes; framework, worker and replicated-buffer costs are additional.
The largest attempted and completed planned size is 1000 for every method
and configuration. This is not an absolute machine capacity limit.

## Interpretation limits

Worker task durations can overlap client phases. Do not add them to
end-to-end time or infer network time by subtraction. Phase medians do
not form an additive decomposition. Logical payload sizes and Dask task
nbytes counters are not total wire bytes. All traffic is local loopback;
inter-machine communication performance is unmeasured.

Only one campaign with five measured samples per configuration was run.
Background load/frequency and explicit affinity are uncontrolled. Ratios
do not have propagated confidence intervals. The cold setup boundary is
appropriate to this experiment but does not measure warm-cluster throughput.
No tuning or rerun was used to hide a slower distributed result.

Reproduce tables and four figures with:
`./.venv/Scripts/python.exe experiments/analyze_results.py --run results/runs/20261210T164921535001Z`

AI assistance: Codex executed the declared local measurements and checked
the data, statistics and figures. All experimental values originate from
program execution, not synthetic fixtures or invented observations.
