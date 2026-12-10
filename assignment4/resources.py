"""Sample process RSS; sampled maxima are not exact lifetime peaks."""
import os
import threading
from time import perf_counter
import psutil

class ProcessMemorySampler:
    def __init__(self, interval_seconds=0.01):
        if interval_seconds <= 0:
            raise ValueError("Sampling interval must be positive")
        self.interval = interval_seconds
        self.root = psutil.Process(os.getpid())
        self.stop_event = threading.Event()
        self.thread = None
        self.samples = 0
        self.max_tree_rss = 0
        self.max_rss = {}
        self.errors = 0
        self.started = None
        self.stopped = None

    def sample(self):
        try:
            processes = [self.root, *self.root.children(recursive=True)]
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            self.errors += 1
            return
        total = 0
        for process in processes:
            try:
                rss = process.memory_info().rss
                key = (process.pid, process.create_time())
                self.max_rss[key] = max(self.max_rss.get(key, 0), rss)
                total += rss
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                self.errors += 1
        self.max_tree_rss = max(self.max_tree_rss, total)
        self.samples += 1

    def _loop(self):
        while not self.stop_event.wait(self.interval):
            self.sample()

    def start(self):
        self.started = perf_counter()
        self.sample()
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()
        return self

    def stop(self):
        self.stop_event.set()
        if self.thread is not None:
            self.thread.join()
        self.sample()
        self.stopped = perf_counter()

    def report(self, worker_inventory=None):
        worker_pids = {item["pid"] for item in (worker_inventory or {}).values()}
        root_pid = self.root.pid
        processes = []
        for (pid, created), maximum in sorted(self.max_rss.items()):
            role = ("client_scheduler_and_supervisors" if worker_inventory else "client") if pid == root_pid else (
                "computation_worker" if pid in worker_pids else "support_process")
            processes.append({"pid": pid, "created_at_epoch_seconds": created,
                              "role": role, "sampled_max_rss_bytes": maximum})
        return {"metric": "psutil process resident set size (RSS), sampled",
                "requested_interval_seconds": self.interval,
                "sample_count": self.samples, "observation_errors": self.errors,
                "sampling_window_seconds": self.stopped-self.started,
                "sampled_max_process_tree_rss_bytes": self.max_tree_rss,
                "observed_process_count": len(processes), "processes": processes,
                "limitations": "Not exact lifetime peaks; tree RSS is sequentially sampled, may double-count shared pages, and is not unique physical RAM. Root includes local scheduler and nanny objects; additional helper processes, if present, are support processes. Sampling surrounds the elapsed timer with small boundary overhead."}
