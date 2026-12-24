# Eval: 20261224-bugs_100-opus

## Summary by Variant

| Variant | Skill | Model | Hash | Samples | Caught | Partial | Missed | Recall (mean ± spread) | Findings / review | Noise / review | Avg tokens | Avg cost / review | Total cost | Avg time |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `custom-flink-opus-5-6` | `custom-flink-review` | `claude-opus-5-6` | `11e88f2bb39c` | 18/18 | 13 | 3 | 2 | 72.2% | 3.3 | 0.4 | 398,677 | $0.878 | $15.81 | 67.4s |

## Per-Sample Verdict Matrix

| Sample | Split | Subsystem | `custom-flink-opus-5-6` |
| --- | --- | --- | --- |
| `FLINK-30878` | dev | `runtime` | caught ($0.43) |
| `FLINK-32490` | dev | `table` | partial ($0.69) |
| `FLINK-33523` | dev | `table-planner` | caught ($1.26) |
| `FLINK-33532` | dev | `network` | partial ($0.70) |
| `FLINK-38770` | dev | `runtime` | caught ($1.60) |
| `FLINK-38773` | holdout | `table-planner` | missed ($1.16) |
| `FLINK-39242` | holdout | `python` | caught ($0.64) |
| `FLINK-39384` | holdout | `python` | caught ($0.57) |
| `FLINK-39495` | holdout | `table-runtime` | missed ($1.28) |
| `FLINK-39547` | holdout | `table-runtime` | caught ($0.77) |
| `FLINK-40016` | holdout | `checkpoint` | caught ($0.98) |
| `FLINK-40264` | dev | `format/avro` | caught ($0.82) |
| `FLINK-40592` | holdout | `metrics` | caught ($0.71) |
| `FLINK-40667` | holdout | `checkpoint` | partial ($0.89) |
| `FLINK-40831` | holdout | `table-runtime` | caught ($0.66) |
| `FLINK-41442` | holdout | `checkpoint` | caught ($0.75) |
| `FLINK-41599` | holdout | `table` | caught ($0.38) |
| `FLINK-41863` | holdout | `state-processor-api` | caught ($1.53) |
