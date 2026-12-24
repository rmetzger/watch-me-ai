# Eval: bugs_mined

## Summary by Variant

| Variant | Skill | Model | Hash | Samples | Caught | Partial | Missed | Recall (mean ± spread) | Findings / review | Noise / review | Accepted (audit) | Avg tokens | Avg cost / review | Total cost | Avg time |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| `multi-flink-opus-judge` | `custom-flink-review-multi` | `claude-sonnet-5-6` | `c3ba07b781a6` | 78/78 | 70 | 4 | 4 | 89.7% | 3.8 | 0.2 | 90% (164/183 findings, 48 reviews) | 1,621,828 | $1.921 | $149.80 | 149.5s |
| `multi-flink-verify` | `custom-flink-review-multi` | `claude-sonnet-5-6` | `0b27c7b987ca` | 78/78 | 68 | 3 | 7 | 87.2% | 3.7 | 0.2 | 93% (168/180 findings, 48 reviews) | 1,930,075 | $2.584 | $201.53 | 198.2s |

## Per-Sample Verdict Matrix

| Sample | Split | Subsystem | `multi-flink-opus-judge` | `multi-flink-verify` |
| --- | --- | --- | --- | --- |
| `FLINK-16796` | dev | `table-planner` | caught ($2.82) | caught ($3.76) |
| `FLINK-17315` | dev | `checkpoint` | caught ($3.73) | caught ($5.76) |
| `FLINK-17440` | dev | `network` | caught ($1.86) | caught ($3.31) |
| `FLINK-17585` | dev | `python` | caught ($2.21) | caught ($2.31) |
| `FLINK-17786` | dev | `sql-client` | caught ($1.08) | caught ($1.18) |
| `FLINK-17986` | dev | `checkpoint` | partial ($1.29) | caught ($1.46) |
| `FLINK-18055` | dev | `sql-client` | caught ($2.93) | caught ($3.17) |
| `FLINK-18087` | dev | `yarn` | caught ($1.48) | caught ($1.69) |
| `FLINK-18142` | dev | `hive` | caught ($2.73) | caught ($3.22) |
| `FLINK-18143` | dev | `python` | caught ($2.04) | caught ($3.28) |
| `FLINK-18372` | dev | `runtime` | caught ($1.15) | caught ($1.64) |
| `FLINK-18520` | dev | `table-planner` | caught ($4.39) | caught ($6.01) |
| `FLINK-18583` | dev | `connectors` | caught ($2.07) | caught ($2.75) |
| `FLINK-18665` | dev | `connectors` | caught ($3.11) | caught ($3.50) |
| `FLINK-18705` | dev | `formats` | caught ($1.84) | caught ($2.16) |
| `FLINK-18760` | dev | `runtime` | partial ($1.28) | partial ($1.98) |
| `FLINK-18893` | dev | `python` | caught ($2.51) | caught ($2.45) |
| `FLINK-18993` | dev | `runtime` | caught ($0.77) | caught ($0.93) |
| `FLINK-18999` | dev | `hive` | missed ($1.67) | missed ($1.72) |
| `FLINK-19281` | dev | `table-planner` | caught ($2.16) | caught ($2.53) |
| `FLINK-19291` | dev | `formats` | caught ($2.06) | caught ($3.06) |
| `FLINK-19417` | dev | `python` | caught ($1.58) | caught ($3.06) |
| `FLINK-19894` | dev | `python` | caught ($2.70) | caught ($3.60) |
| `FLINK-20145` | dev | `checkpoint` | caught ($1.67) | caught ($1.64) |
| `FLINK-20147` | dev | `connectors` | missed ($1.79) | missed ($1.96) |
| `FLINK-20187` | dev | `table` | caught ($0.77) | caught ($0.84) |
| `FLINK-20230` | dev | `table-runtime` | caught ($0.85) | caught ($1.34) |
| `FLINK-20275` | dev | `python` | caught ($1.03) | caught ($1.00) |
| `FLINK-20540` | dev | `connectors` | caught ($2.25) | caught ($4.11) |
| `FLINK-20547` | dev | `network` | caught ($2.14) | caught ($2.76) |
| `FLINK-20722` | dev | `table-runtime` | missed ($3.54) | missed ($5.05) |
| `FLINK-20764` | dev | `datastream` | caught ($2.47) | caught ($2.61) |
| `FLINK-20826` | dev | `table` | caught ($1.16) | caught ($1.16) |
| `FLINK-21829` | dev | `hive` | caught ($1.20) | caught ($1.26) |
| `FLINK-22016` | dev | `table-planner` | caught ($2.06) | caught ($2.56) |
| `FLINK-22055` | dev | `runtime` | caught ($0.77) | caught ($0.82) |
| `FLINK-22167` | dev | `table-planner` | caught ($2.42) | caught ($2.99) |
| `FLINK-22308` | dev | `sql-client` | caught ($0.84) | missed ($0.76) |
| `FLINK-22341` | dev | `hive` | caught ($2.06) | caught ($1.99) |
| `FLINK-22345` | dev | `runtime` | caught ($1.75) | caught ($2.54) |
| `FLINK-22385` | dev | `network` | caught ($0.60) | caught ($0.67) |
| `FLINK-22408` | dev | `table` | caught ($1.76) | missed ($1.89) |
| `FLINK-22443` | dev | `runtime` | caught ($2.08) | caught ($2.70) |
| `FLINK-22559` | dev | `table-planner` | caught ($4.12) | caught ($7.23) |
| `FLINK-22654` | dev | `table` | caught ($0.77) | caught ($0.80) |
| `FLINK-22733` | dev | `python` | caught ($1.45) | caught ($1.48) |
| `FLINK-22863` | dev | `runtime` | caught ($1.93) | caught ($2.09) |
| `FLINK-22982` | dev | `table-planner` | caught ($2.02) | caught ($2.96) |
| `FLINK-22993` | dev | `table-runtime` | caught ($2.95) | caught ($5.02) |
| `FLINK-23025` | dev | `connectors` | caught ($1.78) | caught ($2.66) |
| `FLINK-23030` | dev | `network` | caught ($1.14) | caught ($1.17) |
| `FLINK-23120` | dev | `python` | caught ($3.05) | caught ($3.80) |
| `FLINK-23884` | dev | `checkpoint` | caught ($3.48) | caught ($6.66) |
| `FLINK-24087` | dev | `connectors` | caught ($1.14) | caught ($1.28) |
| `FLINK-24212` | dev | `kubernetes` | caught ($1.67) | caught ($2.10) |
| `FLINK-24233` | dev | `network` | caught ($1.84) | caught ($2.01) |
| `FLINK-24336` | dev | `python` | partial ($1.93) | partial ($2.54) |
| `FLINK-24597` | dev | `state` | caught ($1.37) | caught ($1.84) |
| `FLINK-24671` | dev | `network` | caught ($1.50) | caught ($1.99) |
| `FLINK-25071` | dev | `formats` | missed ($1.38) | missed ($2.04) |
| `FLINK-26039` | dev | `table-runtime` | caught ($2.49) | caught ($4.46) |
| `FLINK-26766` | dev | `state` | caught ($1.36) | caught ($1.54) |
| `FLINK-26819` | dev | `table-runtime` | caught ($1.30) | caught ($2.36) |
| `FLINK-27384` | dev | `hive` | caught ($1.37) | caught ($3.03) |
| `FLINK-27856` | dev | `kubernetes` | caught ($2.02) | caught ($2.70) |
| `FLINK-28804` | dev | `formats` | partial ($3.08) | partial ($4.34) |
| `FLINK-29307` | dev | `checkpoint` | caught ($2.72) | missed ($3.06) |
| `FLINK-29797` | dev | `yarn` | caught ($1.36) | caught ($1.45) |
| `FLINK-29990` | dev | `table` | caught ($1.21) | caught ($1.40) |
| `FLINK-33010` | dev | `table-planner` | caught ($3.76) | caught ($5.44) |
| `FLINK-34117` | dev | `connectors` | caught ($2.33) | caught ($2.41) |
| `FLINK-35098` | dev | `formats` | caught ($2.05) | caught ($4.12) |
| `FLINK-36240` | dev | `metrics` | caught ($0.98) | caught ($1.02) |
| `FLINK-36511` | dev | `runtime` | caught ($1.17) | caught ($0.90) |
| `FLINK-37616` | dev | `python` | caught ($2.57) | caught ($6.06) |
| `FLINK-37663` | dev | `connectors` | caught ($1.43) | caught ($1.51) |
| `FLINK-38754` | dev | `runtime` | caught ($0.51) | caught ($0.91) |
| `FLINK-39790` | dev | `state` | caught ($1.90) | caught ($2.02) |
