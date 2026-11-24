# watch-me-ai: conventions for Claude sessions

Work on this repo happens both in Claude Code cloud sessions and on Robert's
laptop. Chat history does not carry over between them; the repo does.

## Layout

- One top-level directory per project. List new projects in `README.md`.
- Each project keeps its living plan in `<project>/docs/PLAN.md` and a short
  decision log in `<project>/docs/DECISIONS.md`. Read both before starting work.

## Rules

- All state lives in the repo. Update `PLAN.md` (checkboxes, status, new
  decisions) in the same PR as the work it describes. Record decisions in
  `DECISIONS.md`.
- No secrets in the repo. It is (or will be) public. Tokens and keys come
  from environment variables or a git-ignored `.env` / `config/local.toml`.
- Work lands on `main` through PRs that Robert merges. Don't push to `main`.
- Fair use of upstream services (GitHub, Apache JIRA / wiki / lists): fetch
  as rarely as possible, prefer git and local copies, and cache everything. No
  ad-hoc HTTP calls; go through the project's shared HTTP client. Tests never
  touch the network (a test fixture blocks sockets). See
  `flink-pr-reviewer/docs/PLAN.md` section 5.8.
- Write like a person. See the next section.

## Writing style

Nothing written in this repo or in a session should read like chatbot output.
That covers code comments, docstrings, commit messages, PR titles and
descriptions, docs, and chat replies. The rules come from Wikipedia's
[Signs of AI writing](https://en.wikipedia.org/wiki/Wikipedia:Signs_of_AI_writing)
(read November 2026), cut down to what applies outside Wikipedia.

That page warns that scrubbing the surface tells misses the point. LLM text
drifts toward generic, upbeat statements where a person would give a fact.
Fix that first: name the file, the function, the number, the command. If a
sentence would fit in any PR in any repo, delete it.

### Words

- Puffery: pivotal, crucial, vital, robust, seamless, comprehensive, powerful,
  "plays a key role", "a testament to", "underscores the importance of",
  "evolving landscape".
- Stock LLM vocabulary: delve, tapestry, intricate, meticulous, vibrant,
  showcase, foster, enhance, leverage, multifaceted, garner, bolster, "align
  with", "resonate with". Newer models lean on quietly, steady, dependable,
  practical, clearer, matters, prioritize.
- "Serves as", "stands as", "functions as", "boasts", "features" where "is"
  or "has" would do.
- Stiff verbs. Use, try, write, move; not utilize, attempt, author, relocate.
- Vague links like "associated with" or "in connection with". Say what the
  relationship is.
- Unnamed authorities ("experts say", "it is widely considered"). Cite the
  source or drop the claim.

### Sentences

- No trailing "-ing" clause that tacks on fake analysis: "..., ensuring
  reliability", "..., highlighting the need for better tooling".
- No negative parallelism for effect: "not just X, but Y", "it's not X, it's
  Y", "Y rather than X". It's fine when it states a real choice ("read from
  the git mirror rather than the GitHub API").
- No triplets of adjectives or short phrases added for rhythm.
- No hedges or disclaimers: "it's important to note", "while details are
  limited", "based on available information", "this does not by itself
  establish". If something is unknown, say so once.
- No wrap-ups: "In summary", "Overall", a last paragraph that repeats the
  first, "Despite these challenges..." followed by an upbeat ending.
- Don't overcorrect into strings of short, flat sentences. The page lists
  that as a recent tell from models trained to avoid em dashes. Vary length
  the way people do.

### Formatting

- Headings in sentence case. No emoji.
- Bold rarely, and not as a lead-in on every bullet.
- Prose for explanations and arguments. Bullets for lists of parallel items.
- Straight quotes and apostrophes.
- Em dashes rarely. A comma, colon, parentheses, or a new sentence usually
  works better.

### Chat replies

- No openers or closers: "Great question", "Certainly!", "You're absolutely
  right", "I hope this helps", "Let me know if...", "Would you like me
  to...". Ask a question only when the answer changes what happens next.
- Lead with the answer or the result. Don't restate the request.
- Own a mistake in one sentence and fix it. No apology paragraphs.
- Sound like a colleague, not a support desk.

### Commit messages and PR descriptions

Wikipedia's notes on AI edit summaries map straight onto these.

- Say what changed: "Cache JIRA responses for 24h in http.py", not "Enhanced
  caching for improved efficiency".
- No compliance boilerplate: ensured, refined, streamlined, improved clarity,
  for consistency, aligned with best practices.
- Don't list what you left alone ("while preserving existing behavior",
  "retained the original API"). Mention it only if a reviewer would worry
  about it, and then say exactly what.
- Don't oversell testing ("comprehensive tests", "fully verified"). Say what
  ran: "uv run pytest passes; ran flink-reviewer on one real PR by hand".
- No empty section headings. A three-line PR description is fine.
- Keep the Co-Authored-By and "Generated with Claude Code" lines. They are
  disclosure, not style.

### Code comments

- Explain why, a constraint, or an upstream quirk. Don't narrate what the
  next line does.
- No changelog comments ("Updated to use the new client"). Git has that.
- No sales words in docstrings.

## flink-pr-reviewer

```bash
cd flink-pr-reviewer
uv sync
uv run pytest
uv run ruff check . && uv run ruff format --check .
uv run flink-reviewer --help
```
