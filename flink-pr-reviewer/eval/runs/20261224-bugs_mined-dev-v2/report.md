# Eval: bugs_mined

## Summary by Variant

| Variant | Skill | Model | Hash | Samples | Caught | Partial | Missed | Recall (mean ± spread) | Findings / review | Noise / review | Accepted (audit) | Avg tokens | Avg cost / review | Total cost | Avg time |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| `multi-flink-opus-judge` | `custom-flink-review-multi` | `claude-sonnet-5-6` | `9355f6971a56` | 40/40 | 37 | 1 | 2 | 92.5% | 4.2 | 0.3 | n/a | 1,798,696 | $2.063 | $82.54 | 155.9s |
| `multi-flink-sonnet-5-6` | `custom-flink-review-multi` | `claude-sonnet-5-6` | `e1eae96a0f18` | 40/40 | 35 | 2 | 3 | 87.5% | 4.3 | 0.6 | 80% (94/118 findings, 24 reviews) | 1,806,842 | $1.593 | $63.70 | 142.9s |

## Per-Sample Verdict Matrix

| Sample | Split | Subsystem | `multi-flink-opus-judge` | `multi-flink-sonnet-5-6` |
| --- | --- | --- | --- | --- |
| `FLINK-17440` | dev | `network` | caught ($1.71) | caught ($1.30) |
| `FLINK-17786` | dev | `sql-client` | caught ($1.19) | caught ($0.95) |
| `FLINK-18055` | dev | `sql-client` | caught ($2.80) | caught ($2.28) |
| `FLINK-18372` | dev | `runtime` | caught ($0.98) | caught ($0.79) |
| `FLINK-18520` | dev | `table-planner` | caught ($4.12) | missed ($3.03) |
| `FLINK-18583` | dev | `connectors` | caught ($1.99) | caught ($1.54) |
| `FLINK-18665` | dev | `connectors` | caught ($2.65) | caught ($2.17) |
| `FLINK-18705` | dev | `formats` | caught ($1.75) | caught ($1.43) |
| `FLINK-19281` | dev | `table-planner` | caught ($2.07) | caught ($1.66) |
| `FLINK-19291` | dev | `formats` | caught ($1.70) | caught ($1.37) |
| `FLINK-19417` | dev | `python` | caught ($1.47) | caught ($1.20) |
| `FLINK-19894` | dev | `python` | caught ($3.02) | caught ($2.17) |
| `FLINK-20145` | dev | `checkpoint` | caught ($1.55) | caught ($1.37) |
| `FLINK-20275` | dev | `python` | caught ($1.17) | caught ($1.01) |
| `FLINK-20764` | dev | `datastream` | caught ($2.40) | caught ($1.97) |
| `FLINK-22016` | dev | `table-planner` | caught ($1.70) | caught ($1.42) |
| `FLINK-22055` | dev | `runtime` | caught ($0.78) | caught ($0.58) |
| `FLINK-22308` | dev | `sql-client` | missed ($0.53) | missed ($0.43) |
| `FLINK-22341` | dev | `hive` | caught ($2.07) | caught ($1.78) |
| `FLINK-22385` | dev | `network` | caught ($0.67) | caught ($0.56) |
| `FLINK-22559` | dev | `table-planner` | caught ($5.01) | caught ($3.37) |
| `FLINK-22982` | dev | `table-planner` | caught ($2.18) | caught ($1.53) |
| `FLINK-22993` | dev | `table-runtime` | caught ($3.39) | caught ($2.32) |
| `FLINK-23025` | dev | `connectors` | caught ($1.80) | caught ($1.40) |
| `FLINK-23884` | dev | `checkpoint` | caught ($3.62) | caught ($2.46) |
| `FLINK-24212` | dev | `kubernetes` | caught ($1.90) | caught ($1.35) |
| `FLINK-24233` | dev | `network` | caught ($1.95) | caught ($1.60) |
| `FLINK-24336` | dev | `python` | caught ($2.06) | partial ($1.63) |
| `FLINK-24597` | dev | `state` | caught ($1.50) | caught ($1.14) |
| `FLINK-25071` | dev | `formats` | missed ($1.38) | missed ($1.06) |
| `FLINK-26766` | dev | `state` | caught ($1.52) | caught ($1.10) |
| `FLINK-27384` | dev | `hive` | caught ($1.39) | caught ($1.24) |
| `FLINK-27856` | dev | `kubernetes` | caught ($2.37) | caught ($1.90) |
| `FLINK-28804` | dev | `formats` | partial ($3.05) | partial ($2.55) |
| `FLINK-29307` | dev | `checkpoint` | caught ($2.93) | caught ($2.46) |
| `FLINK-29797` | dev | `yarn` | caught ($1.47) | caught ($1.19) |
| `FLINK-33010` | dev | `table-planner` | caught ($4.23) | caught ($2.94) |
| `FLINK-35098` | dev | `formats` | caught ($2.14) | caught ($1.45) |
| `FLINK-36240` | dev | `metrics` | caught ($1.02) | caught ($0.88) |
| `FLINK-37663` | dev | `connectors` | caught ($1.31) | caught ($1.15) |
