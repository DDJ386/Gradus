#!/usr/bin/env bash

# Run every experiment documented in scripts/experiments/README.md.
#
# Each experiment is deliberately executed as three separate stages (run,
# parse, plot).  `set -e` makes a failed benchmark or parser stop the whole
# pipeline, so a figure is never mistaken for a complete experiment when an
# earlier stage failed.

set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/../.." && pwd)"
cd "${REPO_ROOT}"

run_experiment() {
    local name="$1"
    shift

    echo "==> ${name}"
    local module
    for module in "$@"; do
        echo "    running ${module}"
        python3 -m "${module}"
    done
    echo "<== ${name}"
}

run_experiment "Pasha HWcc Capacity" \
    scripts.experiments.run.pasha_hwcc_capacity \
    scripts.experiments.parse.pasha_hwcc_capacity \
    scripts.experiments.plot.pasha_hwcc_capacity

run_experiment "HCR Capacity" \
    scripts.experiments.run.e2e_hcr_capacity \
    scripts.experiments.parse.e2e_hcr_capacity \
    scripts.experiments.plot.e2e_hcr_capacity

run_experiment "TwoPLPasha HCR Metrics" \
    scripts.experiments.run.twopl_pasha_hcr_metrics \
    scripts.experiments.parse.twopl_pasha_hcr_metrics \
    scripts.experiments.plot.twopl_pasha_hcr_metrics

run_experiment "Working-Set Size" \
    scripts.experiments.run.e2e_working_set \
    scripts.experiments.parse.e2e_working_set \
    scripts.experiments.plot.e2e_working_set

run_experiment "Ablation" \
    scripts.experiments.run.ablation \
    scripts.experiments.parse.ablation \
    scripts.experiments.plot.ablation

run_experiment "Contention" \
    scripts.experiments.run.contention \
    scripts.experiments.parse.contention \
    scripts.experiments.plot.contention

run_experiment "Promotion Effectiveness" \
    scripts.experiments.run.promotion_effectiveness \
    scripts.experiments.parse.promotion_effectiveness \
    scripts.experiments.plot.promotion_effectiveness

run_experiment "Parameter Sensitivity" \
    scripts.experiments.run.parameter_sensitivity \
    scripts.experiments.parse.parameter_sensitivity \
    scripts.experiments.plot.parameter_sensitivity

echo "All experiments completed successfully."
