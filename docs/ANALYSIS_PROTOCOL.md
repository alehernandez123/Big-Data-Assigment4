# Analysis and reproducible figures

This analysis was prepared before the performance campaign. The recorded
single-machine campaign is results/runs/20261210T164921535001Z; its RESULTS.md
contains actual findings. Functional tests continue to use temporary,
explicitly synthetic fixtures; their values are never evidence about this CPU
or framework. Fixture plots carry a SYNTHETIC TEST DATA watermark and are not
stored as measured results in the repository.

## Commands (repository root, Windows PowerShell)

Install the recorded dependencies into the existing isolated environment:

```powershell
./.venv/Scripts/python.exe -m pip install -r requirements.txt
./.venv/Scripts/python.exe tests/check_analysis.py
```

Only after an actual campaign exists, use its exact timestamped directory:

```powershell
./.venv/Scripts/python.exe experiments/analyze_results.py --run results/runs/TIMESTAMP
```

Use --tables-only to generate CSV/documentation without figures. Analysis does
not execute multiplication, create workers, alter raw observations or grant
instructor permission for a local performance campaign. The explicit local
execution selection and instructor acceptance are recorded separately. Only one
explicit campaign is analysed; no automatic pooling occurs.

## Integrity checks

Validate configuration membership, unique sample/repetition identifiers,
completion statuses, declared repetitions, finite positive total times,
consistent timing modes, numeric types, actual resource counts, logical storage
and result hashes. Raw CSV and detailed JSON samples must agree. Worker/thread
counts and physical-machine count are distinct. A completed status without all
repetitions is rejected rather than silently accepted.

Two warmup trials are excluded from aggregates. Configurations that time out,
fail or lack a final status are listed explicitly. Their partial measured
samples remain untouched in raw.csv/samples.jsonl but are excluded from summary
statistics and ratios. No execution time is assigned to a failed or unattempted
configuration. A missing baseline produces an empty ratio, not zero or infinity.

## Output files under the selected campaign's analysis/ directory

- summary.csv: median, inclusive quartiles, IQR, minimum/maximum for end-to-end,
  client phase durations and sampled maximum process-tree RSS; resource counts,
  repetitions, logical matrix storage and RSS-observation error counts.
- configuration_status.csv: every expected configuration, its completion state,
  retained measured sample count and whether it is included in summaries.
- process_memory.csv: per-trial observed process roles/PIDs and sampled maximum
  RSS. Fresh PIDs from different trials are not treated as one persistent worker.
- distributed_diagnostics.csv: observed client distribution/collection phases,
  maximum worker task duration, logical payloads and framework get_data task-size
  accounting, each labelled separately.
- provenance.json: hashes of input records and analysis code, plus plotting
  version. ANALYSIS_NOTES.md explains boundaries, exclusions and limitations.
- end_to_end.png: runtime median/IQR by matrix size and resource count.
- strong_scaling.png: within-method scaling at fixed n for OpenMP and Dask.
- memory.png: median/IQR of sampled maximum process-tree RSS.
- phase_times.png: separate client phase medians at the largest completed size.

## Distinct performance ratios

basic_relative_speedup = basic sequential median / method median.
The basic i-j-k and other i-k-j algorithms differ, so this ratio is a required
implementation comparison, not an isolated measurement of framework overhead.

within_method_speedup = median(T_method,1) / median(T_method,p).
For Dask this is a strong-scaling comparison of worker processes at a fixed
matrix size, with cold setup included. It is not a comparison of p machines.
For OpenMP it compares thread counts. Within-method efficiency divides this
ratio by p. These ratios are kept distinct and are never substituted silently.

## Interpretation limits

IQR is not a confidence interval; ratio plots have no propagated uncertainty.
The largest size with any completed method is not necessarily feasible for all
methods; consult statuses for each comparison. Never call it the hardware's
absolute limit. Investigate anomalous/superlinear results using evidence.

Worker task durations overlap client phases. Do not sum them with end-to-end
or named phase times. Even non-overlapping phase medians need not sum to the
median total; the phase chart deliberately shows separate bars.

Tree RSS is a sampled sum that can double-count shared pages, not an exact
lifetime peak or unique physical RAM. It excludes the external controller and
teardown. Logical arrays omit framework and replication costs. See the detailed
memory definitions in MEASUREMENT_PROTOCOL.md. Dask transfer counters reflect
managed task-size accounting and do not measure total wire traffic. Local
loopback cannot demonstrate inter-machine network cost or multi-machine RAM.

AI assistance: Codex helped author this analysis, documentation and tests.
No experimental performance values are generated by the tests.
