# Unified experiment scripts

This namespace is the home for the experiment plan in `outline.md`. It has
three independent, module-runnable parts:

- `scripts.experiments.run`: define an experiment matrix and launch runs;
- `scripts.experiments.parse`: parse completed logs and write CSV files;
- `scripts.experiments.plot`: read parsed CSV files and generate figures.

The complete implementation-aligned matrix is documented in
[`PLAN.md`](PLAN.md). It defines Gradus-core versus the full design, byte-based
HCR capacity units, and log-validity criteria for formal runs.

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
Zipf 0.7 and 0.99 over 1, 5, 10, 20, 40, 80, 120, 160, and 200 MiB.

```bash
python3 -m scripts.experiments.run.pasha_hwcc_capacity && \
python3 -m scripts.experiments.parse.pasha_hwcc_capacity && \
python3 -m scripts.experiments.plot.pasha_hwcc_capacity
```

Use `--short` for the 1/200 MiB endpoints and `--repeat-count N` for repeated
runs. Logs, CSV files, and figures are isolated under the corresponding
`pasha_hwcc_capacity` result directories.

### Pasha Working-Set Size

This companion experiment compares `TwoPLPasha` (Tigon) and `PashaLog`
(Tigon+) while varying the working-set size at a fixed 40 MiB byte-based HWcc
budget. It follows the working-set matrix: YCSB uses 50K, 100K, 200K, 400K,
and 600K keys with four read/write mixes; TPCC uses 24, 48, 72, and 96
partitions with 90/90 remote NewOrder/Payment ratios.

```bash
python3 -m scripts.experiments.run.pasha_working_set && \
python3 -m scripts.experiments.parse.pasha_working_set && \
python3 -m scripts.experiments.plot.pasha_working_set
```

Use `--short` for the endpoint validation matrix and `--repeat-count N` for
repeated runs. Results are isolated under `pasha_working_set` directories.

The modules must reuse the existing benchmark runners and parser/plot helpers
where their input and metric contracts match. They must not silently invent
missing workload, topology, metric, or output naming choices.

### System Scalability

The system-scalability experiment measures aggregate commit throughput at
1, 2, 4, and 8 hosts for TPC-C, YCSB 50R/50W, and YCSB 95R/5W. Each host adds
three workers and three partitions. YCSB keeps 100K keys per partition, Zipf
0.99, and 100% cross-partition transactions; TPC-C uses 90/90 remote
NewOrder/Payment ratios. The matrix compares Gradus, Tigon, and Sundial.
The fixed 10 MiB global HCR corresponds to 1,310,720 resident-record entries
at 8 bytes per entry and is divisible by every selected host count, as required
by benchmark context initialization. Keeping this capacity fixed exposes HCR
pressure as the compute and dataset sizes scale.

```bash
python3 -m scripts.experiments.run.system_scalability --repeat-count 3 && \
python3 -m scripts.experiments.parse.system_scalability --repeat-count 3 && \
python3 -m scripts.experiments.plot.system_scalability
```

The parser sums the per-host commit rates for each run, rejects incomplete
runs from repeat averages, and writes host-, run-, and repeat-level CSVs under
`results/parsed/system_scalability/`. The matrix compares Gradus, MEGALON (`PashaLog`), Tigon (`TwoPLPasha`), and Sundial. Use matching repeatable `--host-count`,
`--workload`, and `--protocol` filters on the run and parse stages when
collecting a subset. `--short` keeps the 1-host and 8-host endpoints and uses
a 10-second run with a 5-second warmup.

### Sensitivity to Workload Characteristics

This experiment compares Gradus, MEGALON (`PashaLog`), Tigon (`TwoPLPasha`), and Sundial at
the fixed end-to-end topology and HCR size. YCSB uses 50R/50W, 100% cross-host
accesses, and 100K keys while sweeping Zipf theta over `0.5, 0.7, 0.9, 0.99`.
TPC-C sweeps the NewOrder/Payment cross-warehouse probability pairs
`0/0, 1/15, 10/30, 30/45, 50/60, 70/75, 90/90`.

```bash
python3 -m scripts.experiments.run.workload_sensitivity && \
python3 -m scripts.experiments.parse.workload_sensitivity && \
python3 -m scripts.experiments.plot.workload_sensitivity
```

Use the same `--repeat-count`, `--workload`, `--zipf`, and `--tpcc-ratio`
filters for the run and parse stages. `--short` keeps the two endpoints of
each workload sweep and uses 10 seconds with a 5-second warmup. Logs, CSVs,
and PDF figures are isolated under `workload_sensitivity` result directories.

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
`results/parsed/e2e_hcr_capacity/e2e_hcr_capacity.csv`; throughput is emitted
as a PDF under `results/figures/e2e_hcr_capacity/`.
Run logs are isolated under `results/logs/e2e_hcr_capacity/`.

For a reduced validation run, add `--short` to both run and parse. This keeps
all three protocols and TPCC/YCSB workflow but uses capacities `0MB` and
`30MB` with 10 seconds total runtime and 5 seconds warmup (Tigon is skipped at
`0MB`):

```bash
python3 -m scripts.experiments.run.e2e_hcr_capacity --short \
  --workload tpcc --workload ycsb_r95
python3 -m scripts.experiments.parse.e2e_hcr_capacity --short \
  --workload tpcc --workload ycsb_r95
python3 -m scripts.experiments.plot.e2e_hcr_capacity
```

### TwoPLPasha YCSB Key-Count Metrics

This focused experiment fixes the global TwoPLPasha HCR at 100 MiB using the
byte-budget mode and sweeps YCSB over `50K`, `100K`, `200K`, `400K`, and
`600K` keys. The workload is 50R/50W with Zipf 0.99 and 100% cross-host
accesses. The same experiment also includes one fixed TPCC point with
NewOrder/Payment remote ratios of 90/90. Formal runs use 120 seconds with a
100-second warmup and measure the final 20 seconds. The experiment reports the
stable-window aggregate protocol message rate and CXL table hit rate in one
dual-axis PDF:

```bash
python3 -m scripts.experiments.run.twopl_pasha_key_count_metrics && \
python3 -m scripts.experiments.parse.twopl_pasha_key_count_metrics && \
python3 -m scripts.experiments.plot.twopl_pasha_key_count_metrics
```

The message rate is the sum across all eight hosts of protocol messages
received per second during the post-warmup measurement window. Each cross-host
message is counted once at its receiving worker. The CXL table hit rate is
`hits / lookups`, weighted across hosts and covering remote point lookups and
remote scans on the requesting host. Logs, CSVs, and the figure are written
under the corresponding `twopl_pasha_key_count_metrics` directories in
`results/`. Use `--short` on the run and parse stages to validate TPCC plus the
50K and 600K YCSB endpoints. Use `--workload tpcc` or
`--workload ycsb_r50` to select one workload, and use the same `--repeat-count`
and repeatable `--key-count` filters for both stages.

Before treating a point as steady state, inspect its per-second log lines as
well as the final summary. A stable hit rate does not by itself imply a stable
message rate.

### Working-Set Size

Run the complete working-set matrix (TPCC partition sweep and all four YCSB
key-count sweeps, all three protocols):

```bash
python3 -m scripts.experiments.run.e2e_working_set && \
python3 -m scripts.experiments.parse.e2e_working_set && \
python3 -m scripts.experiments.plot.e2e_working_set
```

The configuration-level CSV is written to
`results/parsed/e2e_working_set/e2e_working_set.csv`; throughput is emitted as
a PDF under `results/figures/e2e_working_set/`.
Run logs are isolated under `results/logs/e2e_working_set/`.

## Ablation Experiment

The ablation matrix compares ownership alone, ownership with message anycast,
ownership with message anycast and the hotset, the complete design with
promotion, and Sundial, in that order. Gradus variants use
`hot_2pl-cold_2pl` and the end-to-end topology. Promotion samples at 0.1 and
has a 1 GiB per-host local-memory budget. The matrix covers TPCC, YCSB 50R/50W,
and YCSB 95R/5W at one non-binding 8,388,608-entry HCR capacity. HCR capacity
scarcity is evaluated separately by the HCR-capacity experiment. All YCSB
workloads use Zipf 0.99; TPCC uses the end-to-end 90/90 remote-ratio
configuration.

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
the figure combines throughput bars with average message-wait lines on a
second y-axis;
bars are ordered ownership, ownership + anycast, ownership + anycast + hotset,
ownership + anycast + hotset + promotion, and Sundial.

Use the same `--repeat-count N` for the run and parse stages when collecting
multiple repetitions. `--workload` may be repeated to select individual
workloads; `--variant` may be repeated to rerun selected variants. A reduced
validation matrix keeps all five variants but only runs
TPCC and YCSB 50R/50W at Zipf 0.99:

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

## Contention Sweep

The contention sweep covers YCSB 50R/50W, YCSB 95R/5W, and TPC-C for Ownership,
Ownership + Anycast, and Ownership + Anycast + Hotset. It uses a fixed
2,097,152-entry HCR and varies the contention ratio over
`0, 10, 25, 50, 75, 100`. For the Zipf-0.99 YCSB workloads this is
`cross_ratio`; for TPC-C the same value is assigned to both
`neworder_remote_ratio` and `payment_remote_ratio`.

```bash
python3 -m scripts.experiments.run.contention && \
python3 -m scripts.experiments.parse.contention && \
python3 -m scripts.experiments.plot.contention
```

Use `--short` on run and parse for the 0%/100% endpoints, repeat
`--cross-ratio` to select individual points, or repeat `--workload` to select
from `ycsb_r50_w50`, `ycsb_r95`, and `tpcc`. Parsing and plotting produce
separate workload series so the different contention-ratio semantics are not
combined.

## Promotion Effectiveness

The promotion experiment isolates locality by keeping cross-host access at 0%
and sweeping YCSB Zipf theta over `0, 0.5, 0.7, 0.9, 0.99`. It compares the
same Gradus configuration with promotion disabled and enabled. The parser also
aggregates promotion/demotion traffic and local-versus-CXL value accesses.

```bash
python3 -m scripts.experiments.run.promotion_effectiveness && \
python3 -m scripts.experiments.parse.promotion_effectiveness && \
python3 -m scripts.experiments.plot.promotion_effectiveness
```

Use `--short` on run and parse for the uniform/0.99 endpoints. Figures report
throughput and the measured local DRAM hit ratio; abort rate is not emitted.

Logs are isolated by repetition, workload, and sweep under
`results/logs/parameter_sensitivity/`. Parsing writes host-level, run-level,
and across-repetition CSV files under
`results/parsed/parameter_sensitivity/`. Throughput figures for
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
