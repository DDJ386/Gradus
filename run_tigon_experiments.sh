#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

RUN_ID="${1:-$(date -u +%Y%m%dT%H%M%SZ)}"
OUT="results/reruns/tigon-${RUN_ID}"
mkdir -p "$OUT"

echo "Results: $OUT"
echo "Starting Tigon formal experiments"

python3 -u -m scripts.experiments.run.e2e_hcr_capacity \
  --protocol Tigon 2>&1 | tee "$OUT/e2e_hcr_capacity.run.log"

python3 -u -m scripts.experiments.run.workload_sensitivity \
  --protocol Tigon 2>&1 | tee "$OUT/workload_sensitivity.run.log"

python3 -u -m scripts.experiments.run.system_scalability \
  --protocol Tigon 2>&1 | tee "$OUT/system_scalability.run.log"

mkdir -p "$OUT/parsed" "$OUT/figures"

python3 -u -m scripts.experiments.parse.e2e_hcr_capacity \
  --protocol Tigon \
  --output-dir "$OUT/parsed/e2e_hcr_capacity"
python3 -u -m scripts.experiments.parse.workload_sensitivity \
  --protocol Tigon \
  --output-dir "$OUT/parsed/workload_sensitivity"
python3 -u -m scripts.experiments.parse.system_scalability \
  --protocol Tigon \
  --output-dir "$OUT/parsed/system_scalability"

python3 -u -m scripts.experiments.plot.e2e_hcr_capacity \
  --input "$OUT/parsed/e2e_hcr_capacity/e2e_hcr_capacity.csv" \
  --output-dir "$OUT/figures/e2e_hcr_capacity"
python3 -u -m scripts.experiments.plot.workload_sensitivity \
  --input "$OUT/parsed/workload_sensitivity/workload_sensitivity.csv" \
  --output-dir "$OUT/figures/workload_sensitivity"
python3 -u -m scripts.experiments.plot.system_scalability \
  --input "$OUT/parsed/system_scalability/system_scalability.csv" \
  --output-dir "$OUT/figures/system_scalability"

echo "All Tigon experiments, parsing, and plotting completed."
echo "Results: $OUT"
