# Flink PR Reviewer

An AI-assisted reviewer for pull requests to [Apache Flink](https://github.com/apache/flink).

_Work in progress._ See [docs/PLAN.md](docs/PLAN.md) for the plan and current status.

Reviews are shown on our own website, not posted to GitHub: submit a PR
through the form, then read the comments and verdict there. Running it on the
VM: [deploy/vm/SETUP.md](deploy/vm/SETUP.md), section 6. Locally:

```bash
uv run flink-reviewer web      # website on http://127.0.0.1:8080
uv run flink-reviewer worker   # reviews queued PRs, one at a time
```

For local use, set `[web] submit_auth = "open"` in `config/local.toml`; by
default the submit form is disabled. The website uses a GitHub sign-in
(`submit_auth = "github"`); SETUP.md sections 6.2 and 6.3 show how to set it up.

Reviews use the multi-agent skill by default (about $2.20 at list prices). For the cheaper
single-agent one (about $0.40), set `[review] skill = "eval/skills/custom-flink-review.md"`
in `config/local.toml`.

`fetch` and the worker also load the PR's Jira ticket and FLIP into
`data/prs/<number>/context.json`, and the reviewer compares the PR with them. Turn that off
with `[review] ticket_context = false`.

One-off review with an eval skill, posted to the PR by hand (D22). `post`
without `--yes` only prints what it would send:

```bash
uv run flink-reviewer fetch 30446
uv run flink-reviewer review 30446 --skill eval/skills/custom-flink-review.md --model claude-opus-5-6
uv run flink-reviewer post 30446          # preview
uv run flink-reviewer post 30446 --yes    # post as a COMMENT review
```

`post` uses `GITHUB_TOKEN`, else the token `gh` is logged in with. It needs
pull-request write access to apache/flink; a fine-grained token limited to
your own repositories gets a 403. A classic token with only `public_repo`
works. Keep it in a file and set it for this one command, so `gh` keeps its
own login:

```bash
GITHUB_TOKEN="$(cat ~/.config/flink-reviewer/github-token)" uv run flink-reviewer post 30446 --yes
```
