# watch-me-ai: conventions for Claude sessions

Work on this repo happens both in Claude Code cloud sessions and on Robert's
laptop. Chat history does not carry over between them; the repo does.

## Layout

- One top-level directory per project. List new projects in `README.md`.
- Each project keeps its living plan in `<project>/docs/PLAN.md` and a short
  decision log in `<project>/docs/DECISIONS.md`. Read both before starting work.

## Rules

- **All state lives in the repo.** Update `PLAN.md` (checkboxes, status, new
  decisions) in the same PR as the work it describes. Record decisions in
  `DECISIONS.md`.
- **No secrets in the repo.** It is (or will be) public. Tokens and keys come
  from environment variables or a git-ignored `.env` / `config/local.toml`.
- **Work lands on `main` through PRs** that Robert merges. Don't push to `main`.
- **Fair use of upstream services** (GitHub, Apache JIRA / wiki / lists): fetch
  as rarely as possible, prefer git and local copies, and cache everything. No
  ad-hoc HTTP calls; go through the project's shared HTTP client. Tests never
  touch the network (a test fixture blocks sockets). See
  `flink-pr-reviewer/docs/PLAN.md` section 5.8.

## flink-pr-reviewer

```bash
cd flink-pr-reviewer
uv sync
uv run pytest
uv run ruff check . && uv run ruff format --check .
uv run flink-reviewer --help
```
