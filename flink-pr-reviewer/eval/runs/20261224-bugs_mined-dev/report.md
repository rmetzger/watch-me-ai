# Eval: bugs_mined

## Summary by Variant

| Variant | Skill | Model | Hash | Samples | Caught | Partial | Missed | Recall (mean ± spread) | Findings / review | Noise / review | Accepted (audit) | Avg tokens | Avg cost / review | Total cost | Avg time |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| `custom-flink-sonnet-5-6` | `custom-flink-review` | `claude-sonnet-5-6` | `6337f4182c5f` | 78/78 | 69 | 2 | 7 | 88.5% | 3.7 | 0.7 | 72% (78/108 findings, 24 reviews) | 397,899 | $0.357 | $27.83 | 62.3s |
| `multi-flink-sonnet-5-6` | `custom-flink-review-multi` | `claude-sonnet-5-6` | `2b1475f00f08` | 40/40 | 34 | 1 | 5 | 85.0% | 4.0 | 0.4 | 83% (76/92 findings, 21 reviews) | 2,248,965 | $1.960 | $78.41 | 139.7s |

## Per-Sample Verdict Matrix

| Sample | Split | Subsystem | `custom-flink-sonnet-5-6` | `multi-flink-sonnet-5-6` |
| --- | --- | --- | --- | --- |
| `FLINK-16796` | dev | `table-planner` | caught ($0.43) | — |
| `FLINK-17315` | dev | `checkpoint` | caught ($0.55) | — |
| `FLINK-17440` | dev | `network` | caught ($0.31) | caught ($1.45) |
| `FLINK-17585` | dev | `python` | caught ($0.52) | — |
| `FLINK-17786` | dev | `sql-client` | caught ($0.23) | caught ($1.18) |
| `FLINK-17986` | dev | `checkpoint` | caught ($0.28) | — |
| `FLINK-18055` | dev | `sql-client` | caught ($0.62) | caught ($2.66) |
| `FLINK-18087` | dev | `yarn` | caught ($0.26) | — |
| `FLINK-18142` | dev | `hive` | caught ($0.48) | — |
| `FLINK-18143` | dev | `python` | caught ($0.35) | — |
| `FLINK-18372` | dev | `runtime` | caught ($0.20) | caught ($0.96) |
| `FLINK-18520` | dev | `table-planner` | caught ($0.78) | missed ($4.44) |
| `FLINK-18583` | dev | `connectors` | caught ($0.35) | caught ($1.98) |
| `FLINK-18665` | dev | `connectors` | missed ($0.60) | partial ($2.87) |
| `FLINK-18705` | dev | `formats` | caught ($0.34) | caught ($1.74) |
| `FLINK-18760` | dev | `runtime` | partial ($0.26) | — |
| `FLINK-18893` | dev | `python` | caught ($0.44) | — |
| `FLINK-18993` | dev | `runtime` | caught ($0.23) | — |
| `FLINK-18999` | dev | `hive` | missed ($0.34) | — |
| `FLINK-19281` | dev | `table-planner` | caught ($0.39) | caught ($1.97) |
| `FLINK-19291` | dev | `formats` | caught ($0.35) | caught ($1.88) |
| `FLINK-19417` | dev | `python` | caught ($0.31) | caught ($1.53) |
| `FLINK-19894` | dev | `python` | missed ($0.47) | missed ($2.48) |
| `FLINK-20145` | dev | `checkpoint` | caught ($0.42) | caught ($1.78) |
| `FLINK-20147` | dev | `connectors` | missed ($0.37) | — |
| `FLINK-20187` | dev | `table` | caught ($0.18) | — |
| `FLINK-20230` | dev | `table-runtime` | caught ($0.20) | — |
| `FLINK-20275` | dev | `python` | caught ($0.26) | caught ($1.20) |
| `FLINK-20540` | dev | `connectors` | caught ($0.42) | — |
| `FLINK-20547` | dev | `network` | caught ($0.38) | — |
| `FLINK-20722` | dev | `table-runtime` | missed ($0.58) | — |
| `FLINK-20764` | dev | `datastream` | caught ($0.40) | caught ($2.07) |
| `FLINK-20826` | dev | `table` | caught ($0.14) | — |
| `FLINK-21829` | dev | `hive` | caught ($0.28) | — |
| `FLINK-22016` | dev | `table-planner` | caught ($0.41) | caught ($1.77) |
| `FLINK-22055` | dev | `runtime` | caught ($0.16) | caught ($0.64) |
| `FLINK-22167` | dev | `table-planner` | caught ($0.32) | — |
| `FLINK-22308` | dev | `sql-client` | caught ($0.15) | missed ($0.72) |
| `FLINK-22341` | dev | `hive` | caught ($0.36) | caught ($2.05) |
| `FLINK-22345` | dev | `runtime` | caught ($0.44) | — |
| `FLINK-22385` | dev | `network` | caught ($0.15) | caught ($0.85) |
| `FLINK-22408` | dev | `table` | missed ($0.35) | — |
| `FLINK-22443` | dev | `runtime` | caught ($0.47) | — |
| `FLINK-22559` | dev | `table-planner` | caught ($0.71) | caught ($3.38) |
| `FLINK-22654` | dev | `table` | caught ($0.14) | — |
| `FLINK-22733` | dev | `python` | caught ($0.35) | — |
| `FLINK-22863` | dev | `runtime` | caught ($0.29) | — |
| `FLINK-22982` | dev | `table-planner` | caught ($0.36) | caught ($1.91) |
| `FLINK-22993` | dev | `table-runtime` | caught ($0.53) | caught ($3.18) |
| `FLINK-23025` | dev | `connectors` | caught ($0.29) | caught ($1.80) |
| `FLINK-23030` | dev | `network` | caught ($0.23) | — |
| `FLINK-23120` | dev | `python` | caught ($0.55) | — |
| `FLINK-23884` | dev | `checkpoint` | caught ($0.44) | caught ($3.26) |
| `FLINK-24087` | dev | `connectors` | caught ($0.28) | — |
| `FLINK-24212` | dev | `kubernetes` | caught ($0.28) | caught ($1.63) |
| `FLINK-24233` | dev | `network` | caught ($0.42) | caught ($2.12) |
| `FLINK-24336` | dev | `python` | caught ($0.37) | caught ($2.08) |
| `FLINK-24597` | dev | `state` | caught ($0.29) | caught ($1.30) |
| `FLINK-24671` | dev | `network` | caught ($0.35) | — |
| `FLINK-25071` | dev | `formats` | missed ($0.28) | missed ($1.32) |
| `FLINK-26039` | dev | `table-runtime` | caught ($0.42) | — |
| `FLINK-26766` | dev | `state` | caught ($0.32) | caught ($1.20) |
| `FLINK-26819` | dev | `table-runtime` | caught ($0.24) | — |
| `FLINK-27384` | dev | `hive` | caught ($0.25) | caught ($1.25) |
| `FLINK-27856` | dev | `kubernetes` | caught ($0.34) | caught ($2.14) |
| `FLINK-28804` | dev | `formats` | partial ($0.55) | missed ($2.82) |
| `FLINK-29307` | dev | `checkpoint` | caught ($0.62) | caught ($3.05) |
| `FLINK-29797` | dev | `yarn` | caught ($0.26) | caught ($1.73) |
| `FLINK-29990` | dev | `table` | caught ($0.23) | — |
| `FLINK-33010` | dev | `table-planner` | caught ($0.64) | caught ($3.52) |
| `FLINK-34117` | dev | `connectors` | caught ($0.40) | — |
| `FLINK-35098` | dev | `formats` | caught ($0.36) | caught ($1.87) |
| `FLINK-36240` | dev | `metrics` | caught ($0.19) | caught ($1.11) |
| `FLINK-36511` | dev | `runtime` | caught ($0.18) | — |
| `FLINK-37616` | dev | `python` | caught ($0.28) | — |
| `FLINK-37663` | dev | `connectors` | caught ($0.29) | caught ($1.52) |
| `FLINK-38754` | dev | `runtime` | caught ($0.14) | — |
| `FLINK-39790` | dev | `state` | caught ($0.44) | — |
