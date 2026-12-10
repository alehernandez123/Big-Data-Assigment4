# Assignment 4 analysis

Analysis of recorded program observations.

Source directory: `C:\Users\herna\OneDrive\Documentos\Universidad\Asignaturas ULPGC\Tercer Curso\Big Data\Big-Data-Assigment4\results\runs\20261210T164921535001Z`.
Instructor permission recorded for this campaign: `pending`.
Complete configurations: 36 / 36.
Measured samples in incomplete configurations, preserved but excluded from aggregates: 0.
Largest attempted size: 1000.
Largest size with at least one completed configuration: 1000.

Inspect configuration_status.csv for feasibility per method and resource count;
a size completed by one method is not necessarily completed by every method.

## Metric definitions

Median and inclusive-interpolated IQR describe 5 declared repetitions.
Raw times and detailed resource observations must agree. Timing boundaries,
resource counts, repetition IDs and output fingerprints are validated.
Warmups are excluded. Partial samples are retained in source files; no
runtime is assigned to timeouts or failed/unattempted configurations.

basic_relative_speedup = basic sequential median / method median.
within_method_speedup = same-method one-resource median / current median.
within_method_efficiency = within_method_speedup / resource count.
Missing baselines yield empty ratios, never zero or an invented value.
Basic i-j-k and other i-k-j algorithms differ; cross-method ratios cannot
isolate framework cost. Dask scaling uses worker processes, not machines.

## Memory and communication limitations

RSS values are sampled maxima, not exact lifetime peaks. Process-tree RSS
may double-count shared pages. Per-worker observations are available in
process_memory.csv; each trial has fresh PIDs and they are not pooled as
the same persistent worker. RSS observation errors remain in summary.csv.
Logical matrix storage excludes framework and replication costs.

Worker task times overlap client phases. Do not sum them with end-to-end
or phase timings. Phase medians are separate summaries, not an additive
breakdown. Logical payload bytes and Dask-accounted get_data task bytes
are not total wire traffic. Physical-network costs cannot be established
on one computer. See docs/MEASUREMENT_PROTOCOL.md for exact boundaries.

IQR is not a confidence interval. Ratios have no propagated uncertainty.
No claim of a hardware bottleneck follows from timing alone.

AI assistance: Codex helped implement and test the analysis scripts.
