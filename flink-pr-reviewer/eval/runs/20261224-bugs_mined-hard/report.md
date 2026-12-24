# Eval: bugs_mined

## Summary by Variant

| Variant | Skill | Model | Hash | Samples | Caught | Partial | Missed | Recall (mean ± spread) | Findings / review | Noise / review | Accepted (audit) | Avg tokens | Avg cost / review | Total cost | Avg time |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| `custom-flink-sonnet-5-6` | `custom-flink-review` | `claude-sonnet-5-6` | `6337f4182c5f` | 27/27 | 2 | 8 | 17 | 7.4% ± 5.6% | 4.1 | 0.9 | n/a | 443,945 | $0.340 | $9.19 | 70.5s |
| `multi-flink-sonnet-5-6` | `custom-flink-review-multi` | `claude-sonnet-5-6` | `e1eae96a0f18` | 27/27 | 5 | 7 | 15 | 18.5% ± 11.1% | 5.3 | 0.7 | n/a | 2,067,207 | $1.638 | $44.24 | 142.9s |

## Per-Sample Verdict Matrix

| Sample | Split | Subsystem | `custom-flink-sonnet-5-6` | `multi-flink-sonnet-5-6` |
| --- | --- | --- | --- | --- |
| `FLINK-18665` | dev | `connectors` | partial ($0.34) | partial ($2.35) |
| `FLINK-18760` | dev | `runtime` | partial ($0.18) | partial ($0.88) |
| `FLINK-18999` | dev | `hive` | missed ($0.28) | missed ($1.24) |
| `FLINK-19894` | dev | `python` | missed ($0.32) | missed ($1.43) |
| `FLINK-20147` | dev | `connectors` | missed ($0.24) | missed ($1.41) |
| `FLINK-20722` | dev | `table-runtime` | missed ($0.44) | missed ($2.06) |
| `FLINK-22408` | dev | `table` | caught ($0.23) | caught ($1.10) |
| `FLINK-25071` | dev | `formats` | missed ($0.25) | missed ($0.80) |
| `FLINK-28804` | dev | `formats` | partial ($0.43) | missed ($1.87) |
