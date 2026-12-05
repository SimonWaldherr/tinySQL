import csv
import re
import statistics
import sys
from collections import defaultdict
from pathlib import Path


engines = ("tinySQL", "SQLite-C", "SQLite-modernc", "MariaDB")
workloads = (
    "PointPK", "Range32", "Group64", "Join256", "ForecastBinary6000",
    "ForecastDecimal6000", "Insert100Rollback",
)
result = re.compile(
    r"^BenchmarkFourEngines/([^/]+)/([^\s]+)\s+(\d+)\s+([\d.]+) ns/op"
    r"\s+(\d+) B/op\s+(\d+) allocs/op$"
)
samples = defaultdict(list)
directory = Path(sys.argv[1])
for sample in range(1, 6):
    for engine in engines:
        path = directory / f"{sample}-{engine}.txt"
        for line in path.read_text().splitlines():
            match = result.fullmatch(line)
            if match:
                name, workload, _, ns, bytes_per_op, allocs = match.groups()
                if name != engine or workload not in workloads:
                    raise ValueError(f"unexpected benchmark in {path}: {line}")
                samples[workload, engine].append((float(ns), int(bytes_per_op), int(allocs)))

writer = csv.writer(sys.stdout, delimiter="\t", lineterminator="\n")
writer.writerow(("workload", "engine", "median_ns/op", "min_ns/op", "max_ns/op",
                 "median_B/op", "median_allocs/op", "samples"))
for workload in workloads:
    for engine in engines:
        measurements = samples[workload, engine]
        if len(measurements) != 5:
            raise ValueError(f"{workload}/{engine}: expected 5 samples, got {len(measurements)}")
        ns, bytes_per_op, allocs = zip(*measurements)
        writer.writerow((workload, engine, statistics.median(ns), min(ns), max(ns),
                         statistics.median(bytes_per_op), statistics.median(allocs), len(ns)))
