# Flink PR Reviewer

An AI-assisted reviewer for pull requests to [Apache Flink](https://github.com/apache/flink).

_Work in progress._ See [docs/PLAN.md](docs/PLAN.md) for the plan and current status.

Reviews are shown on our own website, never posted to GitHub: submit a PR
through the form, then read the comments and verdict there. Running it on the
VM: [deploy/vm/SETUP.md](deploy/vm/SETUP.md), section 6. Locally:

```bash
uv run flink-reviewer web      # website on http://127.0.0.1:8080
uv run flink-reviewer worker   # reviews queued PRs, one at a time
```

For local use, set `[web] submit_auth = "open"` in `config/local.toml`; by
default the submit form needs Cloudflare Access.
