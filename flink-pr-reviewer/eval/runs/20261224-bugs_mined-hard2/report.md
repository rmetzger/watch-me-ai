# Eval: bugs_mined

## Summary by Variant

| Variant | Skill | Model | Hash | Samples | Caught | Partial | Missed | Recall (mean ± spread) | Findings / review | Noise / review | Accepted (audit) | Avg tokens | Avg cost / review | Total cost | Avg time |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| `custom-flink-opus-5-6` | `custom-flink-review` | `claude-opus-5-6` | `11e88f2bb39c` | 9/9 | 2 | 2 | 5 | 22.2% | 4.0 | 0.1 | n/a | 401,297 | $0.927 | $8.34 | 71.6s |
| `x-multi-opus` | `custom-flink-review-multi` | `claude-opus-5-6` | `3df8eecf8c44` | 9/9 | 5 | 1 | 3 | 55.6% | 5.4 | 0.3 | n/a | 1,753,648 | $4.215 | $37.94 | 213.9s |
| `x-single-sonnet-xhigh` | `custom-flink-review` | `claude-sonnet-5-6` | `45f15a073718` | 9/9 | 2 | 3 | 4 | 22.2% | 5.2 | 1.0 | n/a | 1,113,905 | $0.768 | $6.91 | 163.8s |

## Per-Sample Verdict Matrix

| Sample | Split | Subsystem | `custom-flink-opus-5-6` | `x-multi-opus` | `x-single-sonnet-xhigh` |
| --- | --- | --- | --- | --- | --- |
| `FLINK-18665` | dev | `connectors` | missed ($1.23) | caught ($5.73) | caught ($0.98) |
| `FLINK-18760` | dev | `runtime` | partial ($0.58) | caught ($2.63) | partial ($0.53) |
| `FLINK-18999` | dev | `hive` | missed ($0.70) | missed ($2.70) | partial ($0.61) |
| `FLINK-19894` | dev | `python` | caught ($0.89) | caught ($4.93) | missed ($0.87) |
| `FLINK-20147` | dev | `connectors` | missed ($0.85) | caught ($3.96) | missed ($0.56) |
| `FLINK-20722` | dev | `table-runtime` | missed ($1.72) | missed ($6.82) | missed ($1.30) |
| `FLINK-22408` | dev | `table` | caught ($0.62) | caught ($2.78) | caught ($0.61) |
| `FLINK-25071` | dev | `formats` | missed ($0.52) | missed ($2.55) | missed ($0.51) |
| `FLINK-28804` | dev | `formats` | partial ($1.23) | partial ($5.83) | partial ($0.95) |
