# Eval: bugs_100

## Summary by Variant

| Variant | Skill | Model | Hash | Samples | Caught | Partial | Missed | Recall (mean ± spread) | Findings / review | Noise / review | Accepted (audit) | Avg tokens | Avg cost / review | Total cost | Avg time |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| `multi-flink-opus-judge` | `custom-flink-review-multi` | `claude-sonnet-5-6` | `c3ba07b781a6` | 100/100 | 69 | 11 | 20 | 69.0% | 3.7 | 0.3 | n/a | 1,675,777 | $1.970 | $196.96 | 168.9s |

## Per-Sample Verdict Matrix

| Sample | Split | Subsystem | `multi-flink-opus-judge` |
| --- | --- | --- | --- |
| `FLINK-27800` | dev | `datastream` | caught ($0.91) |
| `FLINK-29558` | dev | `table-planner` | missed ($1.80) |
| `FLINK-29852` | dev | `runtime` | caught ($0.90) |
| `FLINK-30006` | dev | `table-planner` | caught ($1.61) |
| `FLINK-30561` | dev | `runtime` | caught ($2.11) |
| `FLINK-30567` | dev | `hive` | caught ($4.03) |
| `FLINK-30586` | dev | `table-planner` | caught ($4.09) |
| `FLINK-30637` | dev | `python` | missed ($3.08) |
| `FLINK-30803` | dev | `python` | caught ($0.97) |
| `FLINK-30878` | dev | `runtime` | caught ($1.20) |
| `FLINK-30889` | dev | `core` | caught ($1.18) |
| `FLINK-30899` | dev | `connectors` | caught ($2.75) |
| `FLINK-31137` | dev | `hive` | missed ($2.11) |
| `FLINK-31169` | dev | `kubernetes` | partial ($0.97) |
| `FLINK-31393` | dev | `network` | caught ($2.17) |
| `FLINK-31628` | dev | `datastream` | caught ($0.74) |
| `FLINK-31690` | dev | `python` | missed ($3.52) |
| `FLINK-31974` | dev | `kubernetes` | caught ($0.76) |
| `FLINK-32094` | dev | `runtime` | partial ($1.80) |
| `FLINK-32110` | dev | `python` | caught ($3.59) |
| `FLINK-32411` | dev | `runtime` | caught ($1.41) |
| `FLINK-32490` | dev | `table` | missed ($1.47) |
| `FLINK-32569` | dev | `table` | missed ($0.81) |
| `FLINK-32680` | dev | `datastream` | caught ($0.69) |
| `FLINK-32876` | dev | `runtime` | caught ($1.26) |
| `FLINK-32882` | dev | `runtime` | caught ($1.39) |
| `FLINK-32976` | dev | `runtime` | caught ($1.78) |
| `FLINK-33289` | dev | `core` | caught ($1.71) |
| `FLINK-33523` | dev | `table-planner` | caught ($3.00) |
| `FLINK-33532` | dev | `network` | partial ($1.52) |
| `FLINK-33960` | dev | `runtime` | caught ($1.65) |
| `FLINK-34051` | dev | `checkpoint` | caught ($1.83) |
| `FLINK-34063` | dev | `state` | caught ($1.43) |
| `FLINK-34066` | dev | `table-runtime` | caught ($2.25) |
| `FLINK-34100` | dev | `table-runtime` | missed ($2.79) |
| `FLINK-34149` | dev | `core` | caught ($3.02) |
| `FLINK-34353` | dev | `table-planner` | caught ($2.64) |
| `FLINK-34517` | dev | `table-planner` | caught ($2.26) |
| `FLINK-34518` | dev | `runtime` | partial ($1.95) |
| `FLINK-34902` | dev | `table-planner` | missed ($1.71) |
| `FLINK-34913` | dev | `checkpoint` | missed ($0.54) |
| `FLINK-35184` | dev | `table-runtime` | caught ($1.43) |
| `FLINK-35197` | dev | `table` | caught ($1.05) |
| `FLINK-35351` | dev | `checkpoint` | partial ($3.00) |
| `FLINK-35522` | dev | `runtime` | caught ($2.41) |
| `FLINK-35531` | dev | `fs` | caught ($1.81) |
| `FLINK-35556` | dev | `state/rocksdb` | caught ($1.89) |
| `FLINK-35784` | dev | `checkpoint` | caught ($2.29) |
| `FLINK-35803` | dev | `checkpoint` | partial ($2.21) |
| `FLINK-35887` | dev | `core` | caught ($2.22) |
| `FLINK-36000` | dev | `table-planner` | caught ($3.15) |
| `FLINK-36125` | dev | `checkpoint` | missed ($1.12) |
| `FLINK-36146` | dev | `connectors` | missed ($1.03) |
| `FLINK-36283` | holdout | `table-planner` | caught ($2.37) |
| `FLINK-36405` | dev | `hive` | caught ($1.69) |
| `FLINK-36423` | dev | `runtime` | caught ($2.26) |
| `FLINK-36433` | dev | `runtime` | caught ($1.35) |
| `FLINK-36530` | dev | `state` | caught ($1.05) |
| `FLINK-36533` | dev | `network` | caught ($1.25) |
| `FLINK-36856` | dev | `runtime` | missed ($1.55) |
| `FLINK-36859` | dev | `runtime` | partial ($2.34) |
| `FLINK-36994` | dev | `table-planner` | caught ($2.85) |
| `FLINK-37098` | holdout | `table` | caught ($3.53) |
| `FLINK-37133` | dev | `table` | missed ($1.43) |
| `FLINK-37183` | dev | `clients` | caught ($0.84) |
| `FLINK-37301` | holdout | `state/forst` | missed ($3.60) |
| `FLINK-37420` | holdout | `state` | caught ($2.50) |
| `FLINK-37437` | holdout | `state/forst` | partial ($2.72) |
| `FLINK-37545` | holdout | `runtime` | caught ($0.91) |
| `FLINK-37803` | dev | `table` | caught ($1.59) |
| `FLINK-37870` | holdout | `runtime` | caught ($1.49) |
| `FLINK-38030` | holdout | `table-planner` | caught ($2.82) |
| `FLINK-38082` | dev | `datastream` | partial ($2.25) |
| `FLINK-38098` | dev | `rest` | caught ($2.04) |
| `FLINK-38131` | dev | `checkpoint` | caught ($1.10) |
| `FLINK-38537` | dev | `rest` | missed ($1.62) |
| `FLINK-38709` | dev | `table-planner` | caught ($2.20) |
| `FLINK-38770` | dev | `runtime` | caught ($3.73) |
| `FLINK-38773` | holdout | `table-planner` | missed ($2.77) |
| `FLINK-39242` | holdout | `python` | caught ($2.14) |
| `FLINK-39355` | dev | `table-planner` | missed ($1.16) |
| `FLINK-39384` | holdout | `python` | caught ($1.29) |
| `FLINK-39495` | holdout | `table-runtime` | partial ($3.53) |
| `FLINK-39547` | holdout | `table-runtime` | caught ($1.84) |
| `FLINK-39909` | dev | `state` | caught ($2.38) |
| `FLINK-40016` | holdout | `checkpoint` | caught ($2.51) |
| `FLINK-40022` | dev | `table` | missed ($3.55) |
| `FLINK-40264` | dev | `format/avro` | caught ($2.26) |
| `FLINK-40327` | holdout | `state/forst` | caught ($1.20) |
| `FLINK-40332` | dev | `table` | partial ($1.25) |
| `FLINK-40335` | dev | `network` | caught ($1.96) |
| `FLINK-40370` | holdout | `python` | caught ($1.10) |
| `FLINK-40592` | holdout | `metrics` | caught ($1.87) |
| `FLINK-40606` | dev | `table-planner` | missed ($3.58) |
| `FLINK-40628` | dev | `python` | caught ($1.12) |
| `FLINK-40667` | holdout | `checkpoint` | missed ($1.87) |
| `FLINK-40831` | holdout | `table-runtime` | caught ($1.74) |
| `FLINK-41442` | holdout | `checkpoint` | caught ($2.18) |
| `FLINK-41599` | holdout | `table` | caught ($1.15) |
| `FLINK-41863` | holdout | `state-processor-api` | caught ($2.44) |
