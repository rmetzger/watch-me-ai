# Eval: 20261223-bugs_10

## Summary by Variant

| Variant | Skill | Model | Hash | Samples | Caught | Partial | Missed | Recall (mean ± spread) | Findings / review | Noise / review | Avg tokens | Avg cost / review | Total cost | Avg time |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `claude-review-gemini-helium-high` | `claude-code-review` | `gemini-helium-high` | `af27b480f835` | 10/10 | 6 | 3 | 1 | 60.0% | 3.6 | 0.9 | 888,485 | n/a | n/a | 292.9s |
| `claude-review-opus-5-6` | `claude-code-review` | `claude-opus-5-6` | `49d2928ed811` | 10/10 | 6 | 2 | 2 | 60.0% | 2.5 | 0.6 | 274,858 | $0.658 | $6.58 | 52.4s |
| `claude-review-sonnet-5-6` | `claude-code-review` | `claude-sonnet-5-6` | `3299222e1ab9` | 10/10 | 4 | 1 | 5 | 40.0% | 2.2 | 0.4 | 345,269 | $0.296 | $2.96 | 54.5s |
| `custom-flink-gemini-helium-high` | `custom-flink-review` | `gemini-helium-high` | `fc1d413bec00` | 10/10 | 5 | 3 | 2 | 50.0% | 4.7 | 1.3 | 1,230,238 | n/a | n/a | 146.3s |
| `custom-flink-opus-5-6` | `custom-flink-review` | `claude-opus-5-6` | `11e88f2bb39c` | 10/10 | 8 | 2 | 0 | 80.0% | 3.6 | 0.4 | 413,201 | $0.917 | $9.17 | 95.3s |
| `custom-flink-sonnet-5-6` | `custom-flink-review` | `claude-sonnet-5-6` | `6337f4182c5f` | 10/10 | 8 | 2 | 0 | 80.0% | 3.4 | 0.6 | 439,075 | $0.371 | $3.71 | 77.6s |
| `mattpocock-gemini-helium-high` | `mattpocock-code-review` | `gemini-helium-high` | `856d839a00d2` | 10/10 | 4 | 3 | 3 | 40.0% | 19.5 | 13.2 | 515,648 | n/a | n/a | 205.9s |
| `mattpocock-opus-5-6` | `mattpocock-code-review` | `claude-opus-5-6` | `effdc3d77587` | 10/10 | 7 | 2 | 1 | 70.0% | 9.5 | 4.4 | 378,027 | $0.908 | $9.08 | 79.6s |
| `mattpocock-sonnet-5-6` | `mattpocock-code-review` | `claude-sonnet-5-6` | `edd8126d3b53` | 10/10 | 7 | 3 | 0 | 70.0% | 9.8 | 4.9 | 431,364 | $0.516 | $5.16 | 107.6s |

## Per-Sample Verdict Matrix

| Sample | Split | Subsystem | `claude-review-gemini-helium-high` | `claude-review-opus-5-6` | `claude-review-sonnet-5-6` | `custom-flink-gemini-helium-high` | `custom-flink-opus-5-6` | `custom-flink-sonnet-5-6` | `mattpocock-gemini-helium-high` | `mattpocock-opus-5-6` | `mattpocock-sonnet-5-6` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `FLINK-30878` | dev | `runtime` | caught | caught ($0.44) | caught ($0.15) | caught | caught ($0.53) | caught ($0.17) | caught | caught ($0.61) | caught ($0.49) |
| `FLINK-32490` | dev | `table` | partial | partial ($0.52) | partial ($0.21) | partial | partial ($0.66) | partial ($0.21) | partial | partial ($0.76) | partial ($0.49) |
| `FLINK-33523` | dev | `table-planner` | caught | caught ($0.52) | caught ($0.20) | caught | caught ($1.14) | caught ($0.38) | caught | caught ($1.03) | caught ($0.65) |
| `FLINK-33532` | dev | `network` | partial | partial ($0.61) | missed ($0.19) | partial | partial ($0.62) | partial ($0.33) | partial | partial ($0.47) | partial ($0.28) |
| `FLINK-38770` | dev | `runtime` | caught | caught ($1.25) | missed ($0.64) | missed | caught ($1.78) | caught ($0.75) | missed | caught ($1.23) | caught ($0.65) |
| `FLINK-40016` | holdout | `checkpoint` | missed | missed ($0.90) | missed ($0.42) | missed | caught ($0.89) | caught ($0.51) | missed | missed ($1.02) | caught ($0.61) |
| `FLINK-40264` | dev | `format/avro` | caught | caught ($0.70) | caught ($0.38) | caught | caught ($1.01) | caught ($0.42) | caught | caught ($0.90) | caught ($0.83) |
| `FLINK-41442` | holdout | `checkpoint` | partial | caught ($0.58) | missed ($0.26) | partial | caught ($0.94) | caught ($0.31) | partial | caught ($0.88) | partial ($0.26) |
| `FLINK-41599` | holdout | `table` | caught | caught ($0.41) | caught ($0.22) | caught | caught ($0.43) | caught ($0.22) | caught | caught ($0.83) | caught ($0.25) |
| `FLINK-41863` | holdout | `state-processor-api` | caught | missed ($0.66) | missed ($0.29) | caught | caught ($1.17) | caught ($0.39) | missed | caught ($1.34) | caught ($0.65) |
