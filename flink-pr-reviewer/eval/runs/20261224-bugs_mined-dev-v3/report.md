# Eval: bugs_mined

## Summary by Variant

| Variant | Skill | Model | Hash | Samples | Caught | Partial | Missed | Recall (mean ± spread) | Findings / review | Noise / review | Accepted (audit) | Avg tokens | Avg cost / review | Total cost | Avg time |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| `multi-flink-opus-judge` | `custom-flink-review-multi` | `claude-sonnet-5-6` | `c3ba07b781a6` | 40/40 | 37 | 2 | 1 | 92.5% | 3.8 | 0.2 | 93% (98/105 findings, 24 reviews) | 1,771,855 | $2.027 | $81.10 | 143.2s |
| `multi-flink-sonnet-5-6` | `custom-flink-review-multi` | `claude-sonnet-5-6` | `3cf01ea94a4d` | 40/40 | 36 | 1 | 3 | 90.0% | 3.8 | 0.2 | 88% (92/105 findings, 24 reviews) | 1,794,235 | $1.593 | $63.71 | 129.2s |

## Per-Sample Verdict Matrix

| Sample | Split | Subsystem | `multi-flink-opus-judge` | `multi-flink-sonnet-5-6` |
| --- | --- | --- | --- | --- |
| `FLINK-17440` | dev | `network` | caught ($1.86) | caught ($1.36) |
| `FLINK-17786` | dev | `sql-client` | caught ($1.08) | caught ($0.94) |
| `FLINK-18055` | dev | `sql-client` | caught ($2.93) | caught ($2.42) |
| `FLINK-18372` | dev | `runtime` | caught ($1.15) | caught ($0.91) |
| `FLINK-18520` | dev | `table-planner` | caught ($4.39) | missed ($3.36) |
| `FLINK-18583` | dev | `connectors` | caught ($2.07) | caught ($1.73) |
| `FLINK-18665` | dev | `connectors` | caught ($3.11) | caught ($2.25) |
| `FLINK-18705` | dev | `formats` | caught ($1.84) | caught ($1.57) |
| `FLINK-19281` | dev | `table-planner` | caught ($2.16) | caught ($1.75) |
| `FLINK-19291` | dev | `formats` | caught ($2.06) | caught ($1.60) |
| `FLINK-19417` | dev | `python` | caught ($1.58) | caught ($1.31) |
| `FLINK-19894` | dev | `python` | caught ($2.70) | caught ($1.99) |
| `FLINK-20145` | dev | `checkpoint` | caught ($1.67) | caught ($1.41) |
| `FLINK-20275` | dev | `python` | caught ($1.03) | caught ($0.87) |
| `FLINK-20764` | dev | `datastream` | caught ($2.47) | caught ($1.83) |
| `FLINK-22016` | dev | `table-planner` | caught ($2.06) | caught ($1.68) |
| `FLINK-22055` | dev | `runtime` | caught ($0.77) | caught ($0.59) |
| `FLINK-22308` | dev | `sql-client` | caught ($0.84) | caught ($0.69) |
| `FLINK-22341` | dev | `hive` | caught ($2.06) | caught ($1.59) |
| `FLINK-22385` | dev | `network` | caught ($0.60) | caught ($0.49) |
| `FLINK-22559` | dev | `table-planner` | caught ($4.12) | caught ($2.68) |
| `FLINK-22982` | dev | `table-planner` | caught ($2.02) | caught ($1.47) |
| `FLINK-22993` | dev | `table-runtime` | caught ($2.95) | caught ($2.33) |
| `FLINK-23025` | dev | `connectors` | caught ($1.78) | caught ($1.29) |
| `FLINK-23884` | dev | `checkpoint` | caught ($3.48) | caught ($2.55) |
| `FLINK-24212` | dev | `kubernetes` | caught ($1.67) | caught ($1.31) |
| `FLINK-24233` | dev | `network` | caught ($1.84) | caught ($1.53) |
| `FLINK-24336` | dev | `python` | partial ($1.93) | missed ($1.55) |
| `FLINK-24597` | dev | `state` | caught ($1.37) | caught ($1.20) |
| `FLINK-25071` | dev | `formats` | missed ($1.38) | missed ($1.18) |
| `FLINK-26766` | dev | `state` | caught ($1.36) | caught ($1.10) |
| `FLINK-27384` | dev | `hive` | caught ($1.37) | caught ($1.09) |
| `FLINK-27856` | dev | `kubernetes` | caught ($2.02) | caught ($1.64) |
| `FLINK-28804` | dev | `formats` | partial ($3.08) | partial ($2.31) |
| `FLINK-29307` | dev | `checkpoint` | caught ($2.72) | caught ($2.28) |
| `FLINK-29797` | dev | `yarn` | caught ($1.36) | caught ($1.15) |
| `FLINK-33010` | dev | `table-planner` | caught ($3.76) | caught ($3.05) |
| `FLINK-35098` | dev | `formats` | caught ($2.05) | caught ($1.50) |
| `FLINK-36240` | dev | `metrics` | caught ($0.98) | caught ($0.87) |
| `FLINK-37663` | dev | `connectors` | caught ($1.43) | caught ($1.26) |
