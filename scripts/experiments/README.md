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

### Pasha HWcc Capacity

This experiment compares `TwoPLPasha` (Pasha) and `PashaLog` at equal HWcc
capacity, using byte-based move-out budgets. It runs TPCC and YCSB 50R/50W at
Zipf 0.7 and 0.99 over 5, 10, 20, 40, 80, 120, 160, and 200 MiB.

```bash
python3 -m scripts.experiments.run.pasha_hwcc_capacity && \
python3 -m scripts.experiments.parse.pasha_hwcc_capacity && \
python3 -m scripts.experiments.plot.pasha_hwcc_capacity
```

Use `--short` for the 5/200 MiB endpoints and `--repeat-count N` for repeated
runs. Logs, CSV files, and figures are isolated under the corresponding
`pasha_hwcc_capacity` result directories.

The modules must reuse the existing benchmark runners and parser/plot helpers
where their input and metric contracts match. They must not silently invent
missing workload, topology, metric, or output naming choices.

## Formal End-to-End Experiments

The commands below run the formal matrices, not the short validation modes.
The run stage uses the configured formal durations (YCSB: 60 seconds with 50
seconds warmup; TPCC: 40 seconds with 20 seconds warmup). `--workload` may be
repeated to select a subset; omit it to run all workloads in the matrix.

### HCR Capacity

Run the complete HCR-capacity matrix (TPCC and all four YCSB read/write
mixes, all capacities and all three protocols):

```bash
python3 -m scripts.experiments.run.e2e_hcr_capacity && \
python3 -m scripts.experiments.parse.e2e_hcr_capacity && \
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
python3 -m scripts.experiments.run.e2e_working_set && \
python3 -m scripts.experiments.parse.e2e_working_set && \
python3 -m scripts.experiments.plot.e2e_working_set
```

The configuration-level CSV is written to
`results/parsed/e2e_working_set/e2e_working_set.csv`; throughput and abort
rate are emitted as separate PDFs under `results/figures/e2e_working_set/`.
Run logs are isolated under `results/logs/e2e_working_set/`.

## Ablation Experiment

The ablation matrix compares ownership alone, ownership with the hotset,
ownership with the hotset and promotion, the complete design with message
anycast, and Sundial. Gradus variants use `hot_2pl-cold_2pl` and the end-to-end
topology. Promotion samples at 0.05 and has a 1 GiB per-host local-memory
budget. The matrix covers TPCC, YCSB 50R/50W, and YCSB 95R/5W, each with small
(512-record) and large (8,388,608-record) HCR capacities. All YCSB workloads
use Zipf 0.99; TPCC uses the end-to-end 90/90 remote-ratio configuration.

Run, parse, and plot one complete repetition with:

```bash
python3 -m scripts.experiments.run.ablation && \
python3 -m scripts.experiments.parse.ablation && \
python3 -m scripts.experiments.plot.ablation
```

Logs are isolated by repetition and ablation variant under
`results/logs/ablation/`. Parsing writes `ablation_hosts.csv`,
`ablation_runs.csv`, and the across-repetition `ablation.csv` under
`results/parsed/ablation/`. A single grouped throughput bar chart is written to
`results/figures/ablation/ablation_throughput.pdf`. Each workload is one group;
bars are ordered Sundial, ownership, hotset, promotion, and anycast.

Use the same `--repeat-count N` for the run and parse stages when collecting
multiple repetitions. `--workload` may be repeated to select individual
workloads. A reduced validation matrix keeps all five variants but only runs
TPCC large HCR and YCSB 50R/50W large HCR at Zipf 0.99:

```bash
python3 -m scripts.experiments.run.ablation --short
python3 -m scripts.experiments.parse.ablation --short
python3 -m scripts.experiments.plot.ablation
```

## Parameter Sensitivity

The parameter-sensitivity matrix uses Gradus with message anycast on TPCC and
four YCSB workloads: 100R, 95R/5W, 50R/50W, and 100W. YCSB uses Zipf 0.99.
It varies one parameter at a time while keeping the other parameters at the
complete-system defaults. The four sweeps cover hotset size, hotset sampling
probability, per-host promotion memory, and promotion sampling probability.
Formal TPCC runs use 40 seconds with 20 seconds warmup; formal YCSB runs use
60 seconds with 50 seconds warmup.

Run and process one complete repetition with:

```bash
python3 -m scripts.experiments.run.parameter_sensitivity && \
python3 -m scripts.experiments.parse.parameter_sensitivity && \
python3 -m scripts.experiments.plot.parameter_sensitivity
```

Logs are isolated by repetition, workload, and sweep under
`results/logs/parameter_sensitivity/`. Parsing writes host-level, run-level,
and across-repetition CSV files under
`results/parsed/parameter_sensitivity/`. Throughput and abort-rate figures for
each workload and sweep are written under
`results/figures/parameter_sensitivity/`.

Use the same `--repeat-count N`, `--sweep`, and `--workload` selections for run
and parse. Both selection options may be repeated. For example, append
`--workload tpcc --workload ycsb_r95` to run only those workloads. A reduced
validation matrix runs only the two endpoints of every selected sweep:

```bash
python3 -m scripts.experiments.run.parameter_sensitivity --short
python3 -m scripts.experiments.parse.parameter_sensitivity --short
python3 -m scripts.experiments.plot.parameter_sensitivity
```
