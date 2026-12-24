# Eval: bugs_mined

## Summary by Variant

| Variant | Skill | Model | Hash | Samples | Caught | Partial | Missed | Recall (mean ± spread) | Findings / review | Noise / review | Accepted (audit) | Avg tokens | Avg cost / review | Total cost | Avg time |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| `custom-flink-sonnet-5-6` | `custom-flink-review` | `claude-sonnet-5-6` | `6337f4182c5f` | 53/53 | 40 | 3 | 10 | 75.5% | 4.2 | 0.8 | 66% (60/91 findings, 24 reviews) | 411,870 | $0.377 | $20.00 | 61.2s |
| `multi-flink-opus-judge` | `custom-flink-review-multi` | `claude-sonnet-5-6` | `c3ba07b781a6` | 53/53 | 46 | 1 | 6 | 86.8% | 4.4 | 0.3 | 80% (70/88 findings, 24 reviews) | 1,869,690 | $2.180 | $115.51 | 186.8s |

## Per-Sample Verdict Matrix

| Sample | Split | Subsystem | `custom-flink-sonnet-5-6` | `multi-flink-opus-judge` |
| --- | --- | --- | --- | --- |
| `FLINK-23776` | holdout | `runtime` | caught ($0.40) | caught ($2.09) |
| `FLINK-24488` | holdout | `connectors` | missed ($0.19) | caught ($1.28) |
| `FLINK-24586` | holdout | `table-planner` | missed ($0.29) | missed ($1.73) |
| `FLINK-25186` | holdout | `table` | caught ($0.19) | caught ($1.05) |
| `FLINK-25847` | holdout | `runtime` | caught ($0.20) | caught ($1.28) |
| `FLINK-26015` | holdout | `runtime` | caught ($0.48) | caught ($2.61) |
| `FLINK-26231` | holdout | `state` | caught ($0.34) | caught ($2.21) |
| `FLINK-26534` | holdout | `table-planner` | caught ($0.35) | caught ($1.41) |
| `FLINK-26543` | holdout | `python` | caught ($0.43) | missed ($2.92) |
| `FLINK-27089` | holdout | `table-planner` | missed ($0.60) | caught ($4.06) |
| `FLINK-27369` | holdout | `table-planner` | caught ($0.39) | caught ($2.63) |
| `FLINK-27797` | holdout | `python` | caught ($0.34) | caught ($1.92) |
| `FLINK-28036` | holdout | `hive` | caught ($0.48) | caught ($3.34) |
| `FLINK-28240` | holdout | `network` | caught ($0.26) | caught ($1.41) |
| `FLINK-28640` | holdout | `runtime` | caught ($0.33) | caught ($1.60) |
| `FLINK-28696` | holdout | `runtime` | caught ($0.27) | caught ($0.77) |
| `FLINK-28817` | holdout | `connectors` | caught ($0.28) | caught ($1.99) |
| `FLINK-28843` | holdout | `state` | caught ($0.54) | caught ($3.46) |
| `FLINK-28855` | holdout | `hive` | missed ($0.26) | caught ($1.88) |
| `FLINK-28884` | holdout | `network` | partial ($0.45) | caught ($2.85) |
| `FLINK-28890` | holdout | `table-runtime` | missed ($0.49) | missed ($2.67) |
| `FLINK-28956` | holdout | `hive` | caught ($0.26) | caught ($2.12) |
| `FLINK-29059` | holdout | `table` | partial ($0.40) | caught ($2.90) |
| `FLINK-29222` | holdout | `hive` | caught ($0.37) | caught ($2.27) |
| `FLINK-29627` | holdout | `datastream` | caught ($0.34) | caught ($1.71) |
| `FLINK-30239` | holdout | `rest` | caught ($0.36) | caught ($1.79) |
| `FLINK-30538` | holdout | `table` | caught ($0.27) | caught ($1.47) |
| `FLINK-31166` | holdout | `table` | caught ($0.29) | caught ($2.04) |
| `FLINK-32311` | holdout | `runtime` | missed ($0.36) | missed ($2.42) |
| `FLINK-32337` | holdout | `table-runtime` | caught ($0.40) | caught ($1.75) |
| `FLINK-32426` | holdout | `table-planner` | caught ($0.39) | caught ($2.81) |
| `FLINK-32465` | holdout | `runtime` | partial ($0.34) | missed ($1.68) |
| `FLINK-32498` | holdout | `table` | caught ($0.30) | caught ($1.69) |
| `FLINK-32708` | holdout | `network` | caught ($0.39) | caught ($1.99) |
| `FLINK-33088` | holdout | `network` | caught ($0.47) | caught ($3.09) |
| `FLINK-33928` | holdout | `table-planner` | caught ($0.17) | caught ($1.37) |
| `FLINK-34013` | holdout | `runtime` | caught ($0.32) | caught ($1.86) |
| `FLINK-34166` | holdout | `table-runtime` | caught ($0.47) | caught ($3.03) |
| `FLINK-34225` | holdout | `network` | caught ($0.73) | caught ($4.13) |
| `FLINK-34272` | holdout | `runtime` | caught ($0.27) | caught ($1.46) |
| `FLINK-34337` | holdout | `core` | caught ($0.32) | caught ($2.17) |
| `FLINK-35021` | holdout | `table` | caught ($0.58) | caught ($2.67) |
| `FLINK-36896` | holdout | `table` | caught ($0.49) | caught ($2.68) |
| `FLINK-37138` | holdout | `table` | missed ($0.36) | caught ($2.25) |
| `FLINK-37570` | holdout | `metrics` | caught ($0.31) | caught ($1.97) |
| `FLINK-37576` | holdout | `runtime` | caught ($0.59) | caught ($3.39) |
| `FLINK-37976` | holdout | `table-runtime` | caught ($0.25) | caught ($1.31) |
| `FLINK-38286` | holdout | `table-planner` | caught ($0.23) | caught ($1.32) |
| `FLINK-38797` | holdout | `python` | caught ($0.28) | caught ($1.89) |
| `FLINK-39532` | holdout | `python` | missed ($0.74) | caught ($2.98) |
| `FLINK-40373` | holdout | `table-planner` | missed ($0.32) | missed ($1.64) |
| `FLINK-40391` | holdout | `table` | missed ($0.72) | partial ($2.98) |
| `FLINK-40799` | holdout | `table-planner` | caught ($0.34) | caught ($1.52) |
