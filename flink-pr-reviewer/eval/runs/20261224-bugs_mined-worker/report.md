# Eval: bugs_mined

## Summary by Variant

| Variant | Skill | Model | Hash | Samples | Caught | Partial | Missed | Recall (mean ± spread) | Findings / review | Noise / review | Accepted (audit) | Avg tokens | Avg cost / review | Total cost | Avg time |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| `worker-multi-flink` | `custom-flink-review-multi` | `claude-sonnet-5-6` | `5a72edcfe9fd` | 40/40 | 36 | 3 | 1 | 90.0% | 4.1 | 0.3 | 79% (89/112 findings, 24 reviews) | 1,739,148 | $2.217 | $88.69 | 181.1s |

## Per-Sample Verdict Matrix

| Sample | Split | Subsystem | `worker-multi-flink` |
| --- | --- | --- | --- |
| `FLINK-17440` | dev | `network` | caught ($1.90) |
| `FLINK-17786` | dev | `sql-client` | caught ($1.11) |
| `FLINK-18055` | dev | `sql-client` | caught ($3.27) |
| `FLINK-18372` | dev | `runtime` | caught ($1.25) |
| `FLINK-18520` | dev | `table-planner` | caught ($4.71) |
| `FLINK-18583` | dev | `connectors` | caught ($1.94) |
| `FLINK-18665` | dev | `connectors` | caught ($3.49) |
| `FLINK-18705` | dev | `formats` | caught ($1.54) |
| `FLINK-19281` | dev | `table-planner` | caught ($2.70) |
| `FLINK-19291` | dev | `formats` | caught ($1.94) |
| `FLINK-19417` | dev | `python` | caught ($1.57) |
| `FLINK-19894` | dev | `python` | caught ($3.13) |
| `FLINK-20145` | dev | `checkpoint` | caught ($1.52) |
| `FLINK-20275` | dev | `python` | caught ($0.91) |
| `FLINK-20764` | dev | `datastream` | caught ($2.15) |
| `FLINK-22016` | dev | `table-planner` | caught ($1.70) |
| `FLINK-22055` | dev | `runtime` | caught ($0.56) |
| `FLINK-22308` | dev | `sql-client` | caught ($0.65) |
| `FLINK-22341` | dev | `hive` | caught ($2.58) |
| `FLINK-22385` | dev | `network` | caught ($0.55) |
| `FLINK-22559` | dev | `table-planner` | caught ($4.12) |
| `FLINK-22982` | dev | `table-planner` | partial ($2.08) |
| `FLINK-22993` | dev | `table-runtime` | caught ($3.09) |
| `FLINK-23025` | dev | `connectors` | caught ($1.78) |
| `FLINK-23884` | dev | `checkpoint` | caught ($4.31) |
| `FLINK-24212` | dev | `kubernetes` | caught ($1.55) |
| `FLINK-24233` | dev | `network` | caught ($2.17) |
| `FLINK-24336` | dev | `python` | partial ($2.10) |
| `FLINK-24597` | dev | `state` | caught ($1.33) |
| `FLINK-25071` | dev | `formats` | missed ($1.14) |
| `FLINK-26766` | dev | `state` | caught ($1.23) |
| `FLINK-27384` | dev | `hive` | caught ($1.38) |
| `FLINK-27856` | dev | `kubernetes` | caught ($2.26) |
| `FLINK-28804` | dev | `formats` | partial ($3.51) |
| `FLINK-29307` | dev | `checkpoint` | caught ($3.10) |
| `FLINK-29797` | dev | `yarn` | caught ($1.42) |
| `FLINK-33010` | dev | `table-planner` | caught ($8.15) |
| `FLINK-35098` | dev | `formats` | caught ($2.22) |
| `FLINK-36240` | dev | `metrics` | caught ($1.09) |
| `FLINK-37663` | dev | `connectors` | caught ($1.47) |
