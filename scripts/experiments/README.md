# Unified experiment scripts

This namespace is the home for the experiment plan in `outline.md`. It has
three independent, module-runnable parts:

- `scripts.experiments.run`: define an experiment matrix and launch runs;
- `scripts.experiments.parse`: parse completed logs and write CSV files;
- `scripts.experiments.plot`: read parsed CSV files and generate figures.

Each concrete experiment is a named module kept in all three parts. For
example, an experiment named `e2e_hcr_capacity` will eventually expose:

```bash
python3 -m scripts.experiments.run.e2e_hcr_capacity
python3 -m scripts.experiments.parse.e2e_hcr_capacity
python3 -m scripts.experiments.plot.e2e_hcr_capacity
```

The modules must reuse the existing benchmark runners and parser/plot helpers
where their input and metric contracts match. They must not silently invent
missing workload, topology, metric, or output naming choices.

## Formal End-to-End Experiments

The commands below run the formal matrices, not the short validation modes.
The run stage uses the configured formal durations (YCSB: 60 seconds with 30
seconds warmup; TPCC: 40 seconds with 20 seconds warmup). `--workload` may be
repeated to select a subset; omit it to run all workloads in the matrix.

### HCR Capacity

Run the complete HCR-capacity matrix (TPCC and all four YCSB read/write
mixes, all capacities and all three protocols):

```bash
python3 -m scripts.experiments.run.e2e_hcr_capacity
python3 -m scripts.experiments.parse.e2e_hcr_capacity
python3 -m scripts.experiments.plot.e2e_hcr_capacity
```

For the currently requested TPCC plus YCSB 95R/5W subset:

```bash
python3 -m scripts.experiments.run.e2e_hcr_capacity \
  --workload tpcc --workload ycsb_r95
python3 -m scripts.experiments.parse.e2e_hcr_capacity \
  --workload tpcc --workload ycsb_r95
python3 -m scripts.experiments.plot.e2e_hcr_capacity
```

The configuration-level CSV is written to
`results/parsed/e2e_hcr_capacity/e2e_hcr_capacity.csv`; throughput and abort
rate are emitted as separate PDFs under `results/figures/e2e_hcr_capacity/`.
Run logs are isolated under `results/logs/e2e_hcr_capacity/`.

For a reduced validation run, add `--short` to both run and parse. This keeps
all three protocols and TPCC/YCSB workflow but uses capacities `512` and
`8388608` with 10 seconds total runtime and 5 seconds warmup:

```bash
python3 -m scripts.experiments.run.e2e_hcr_capacity --short \
  --workload tpcc --workload ycsb_r95
python3 -m scripts.experiments.parse.e2e_hcr_capacity --short \
  --workload tpcc --workload ycsb_r95
python3 -m scripts.experiments.plot.e2e_hcr_capacity
```

### Working-Set Size

Run the complete working-set matrix (TPCC partition sweep and all four YCSB
key-count sweeps, all three protocols):

```bash
python3 -m scripts.experiments.run.e2e_working_set
python3 -m scripts.experiments.parse.e2e_working_set
python3 -m scripts.experiments.plot.e2e_working_set
```

For the currently requested TPCC plus YCSB 95R/5W subset:

```bash
python3 -m scripts.experiments.run.e2e_working_set \
  --workload tpcc --workload ycsb_r95
python3 -m scripts.experiments.parse.e2e_working_set \
  --workload tpcc --workload ycsb_r95
python3 -m scripts.experiments.plot.e2e_working_set
```

The configuration-level CSV is written to
`results/parsed/e2e_working_set/e2e_working_set.csv`; throughput and abort
rate are emitted as separate PDFs under `results/figures/e2e_working_set/`.
Run logs are isolated under `results/logs/e2e_working_set/`.
