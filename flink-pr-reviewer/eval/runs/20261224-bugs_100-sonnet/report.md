# Eval: bugs_100

## Summary by Variant

| Variant | Skill | Model | Hash | Samples | Caught | Partial | Missed | Recall (mean ± spread) | Findings / review | Noise / review | Avg tokens | Avg cost / review | Total cost | Avg time |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `custom-flink-sonnet-5-6` | `custom-flink-review` | `claude-sonnet-5-6` | `6337f4182c5f` | 100/100 | 66 | 13 | 21 | 66.0% | 4.1 | 0.8 | 375,036 | $0.347 | $34.66 | 64.7s |

## Per-Sample Verdict Matrix

| Sample | Split | Subsystem | `custom-flink-sonnet-5-6` |
| --- | --- | --- | --- |
| `FLINK-27800` | dev | `datastream` | caught ($0.21) |
| `FLINK-29558` | dev | `table-planner` | missed ($0.44) |
| `FLINK-29852` | dev | `runtime` | caught ($0.16) |
| `FLINK-30006` | dev | `table-planner` | caught ($0.29) |
| `FLINK-30561` | dev | `runtime` | caught ($0.41) |
| `FLINK-30567` | dev | `hive` | caught ($0.74) |
| `FLINK-30586` | dev | `table-planner` | caught ($0.59) |
| `FLINK-30637` | dev | `python` | missed ($0.44) |
| `FLINK-30803` | dev | `python` | caught ($0.20) |
| `FLINK-30878` | dev | `runtime` | caught ($0.16) |
| `FLINK-30889` | dev | `core` | caught ($0.19) |
| `FLINK-30899` | dev | `connectors` | caught ($0.45) |
| `FLINK-31137` | dev | `hive` | missed ($0.32) |
| `FLINK-31169` | dev | `kubernetes` | missed ($0.19) |
| `FLINK-31393` | dev | `network` | caught ($0.39) |
| `FLINK-31628` | dev | `datastream` | caught ($0.17) |
| `FLINK-31690` | dev | `python` | missed ($0.70) |
| `FLINK-31974` | dev | `kubernetes` | caught ($0.18) |
| `FLINK-32094` | dev | `runtime` | partial ($0.31) |
| `FLINK-32110` | dev | `python` | caught ($0.63) |
| `FLINK-32411` | dev | `runtime` | caught ($0.30) |
| `FLINK-32490` | dev | `table` | partial ($0.30) |
| `FLINK-32569` | dev | `table` | partial ($0.12) |
| `FLINK-32680` | dev | `datastream` | caught ($0.16) |
| `FLINK-32876` | dev | `runtime` | caught ($0.20) |
| `FLINK-32882` | dev | `runtime` | caught ($0.31) |
| `FLINK-32976` | dev | `runtime` | caught ($0.35) |
| `FLINK-33289` | dev | `core` | caught ($0.29) |
| `FLINK-33523` | dev | `table-planner` | caught ($0.38) |
| `FLINK-33532` | dev | `network` | partial ($0.28) |
| `FLINK-33960` | dev | `runtime` | caught ($0.40) |
| `FLINK-34051` | dev | `checkpoint` | caught ($0.33) |
| `FLINK-34063` | dev | `state` | caught ($0.21) |
| `FLINK-34066` | dev | `table-runtime` | partial ($0.34) |
| `FLINK-34100` | dev | `table-runtime` | missed ($0.58) |
| `FLINK-34149` | dev | `core` | caught ($0.45) |
| `FLINK-34353` | dev | `table-planner` | caught ($0.44) |
| `FLINK-34517` | dev | `table-planner` | partial ($0.33) |
| `FLINK-34518` | dev | `runtime` | partial ($0.43) |
| `FLINK-34902` | dev | `table-planner` | missed ($0.37) |
| `FLINK-34913` | dev | `checkpoint` | partial ($0.11) |
| `FLINK-35184` | dev | `table-runtime` | caught ($0.23) |
| `FLINK-35197` | dev | `table` | caught ($0.20) |
| `FLINK-35351` | dev | `checkpoint` | partial ($0.46) |
| `FLINK-35522` | dev | `runtime` | caught ($0.53) |
| `FLINK-35531` | dev | `fs` | caught ($0.23) |
| `FLINK-35556` | dev | `state/rocksdb` | caught ($0.37) |
| `FLINK-35784` | dev | `checkpoint` | caught ($0.47) |
| `FLINK-35803` | dev | `checkpoint` | missed ($0.37) |
| `FLINK-35887` | dev | `core` | missed ($0.37) |
| `FLINK-36000` | dev | `table-planner` | caught ($0.51) |
| `FLINK-36125` | dev | `checkpoint` | missed ($0.19) |
| `FLINK-36146` | dev | `connectors` | caught ($0.24) |
| `FLINK-36283` | holdout | `table-planner` | caught ($0.46) |
| `FLINK-36405` | dev | `hive` | caught ($0.32) |
| `FLINK-36423` | dev | `runtime` | caught ($0.29) |
| `FLINK-36433` | dev | `runtime` | caught ($0.20) |
| `FLINK-36530` | dev | `state` | caught ($0.23) |
| `FLINK-36533` | dev | `network` | caught ($0.20) |
| `FLINK-36856` | dev | `runtime` | missed ($0.32) |
| `FLINK-36859` | dev | `runtime` | partial ($0.40) |
| `FLINK-36994` | dev | `table-planner` | missed ($0.44) |
| `FLINK-37098` | holdout | `table` | caught ($0.43) |
| `FLINK-37133` | dev | `table` | caught ($0.31) |
| `FLINK-37183` | dev | `clients` | caught ($0.22) |
| `FLINK-37301` | holdout | `state/forst` | missed ($0.59) |
| `FLINK-37420` | holdout | `state` | caught ($0.33) |
| `FLINK-37437` | holdout | `state/forst` | partial ($0.53) |
| `FLINK-37545` | holdout | `runtime` | caught ($0.18) |
| `FLINK-37803` | dev | `table` | caught ($0.12) |
| `FLINK-37870` | holdout | `runtime` | caught ($0.37) |
| `FLINK-38030` | holdout | `table-planner` | caught ($0.47) |
| `FLINK-38082` | dev | `datastream` | partial ($0.38) |
| `FLINK-38098` | dev | `rest` | caught ($0.51) |
| `FLINK-38131` | dev | `checkpoint` | caught ($0.26) |
| `FLINK-38537` | dev | `rest` | caught ($0.31) |
| `FLINK-38709` | dev | `table-planner` | missed ($0.38) |
| `FLINK-38770` | dev | `runtime` | caught ($0.68) |
| `FLINK-38773` | holdout | `table-planner` | missed ($0.45) |
| `FLINK-39242` | holdout | `python` | caught ($0.31) |
| `FLINK-39355` | dev | `table-planner` | missed ($0.27) |
| `FLINK-39384` | holdout | `python` | caught ($0.29) |
| `FLINK-39495` | holdout | `table-runtime` | missed ($0.58) |
| `FLINK-39547` | holdout | `table-runtime` | caught ($0.29) |
| `FLINK-39909` | dev | `state` | caught ($0.40) |
| `FLINK-40016` | holdout | `checkpoint` | caught ($0.44) |
| `FLINK-40022` | dev | `table` | missed ($0.58) |
| `FLINK-40264` | dev | `format/avro` | caught ($0.47) |
| `FLINK-40327` | holdout | `state/forst` | caught ($0.19) |
| `FLINK-40332` | dev | `table` | missed ($0.21) |
| `FLINK-40335` | dev | `network` | caught ($0.35) |
| `FLINK-40370` | holdout | `python` | missed ($0.16) |
| `FLINK-40592` | holdout | `metrics` | caught ($0.29) |
| `FLINK-40606` | dev | `table-planner` | missed ($0.52) |
| `FLINK-40628` | dev | `python` | caught ($0.25) |
| `FLINK-40667` | holdout | `checkpoint` | partial ($0.46) |
| `FLINK-40831` | holdout | `table-runtime` | caught ($0.31) |
| `FLINK-41442` | holdout | `checkpoint` | caught ($0.30) |
| `FLINK-41599` | holdout | `table` | caught ($0.22) |
| `FLINK-41863` | holdout | `state-processor-api` | caught ($0.40) |
