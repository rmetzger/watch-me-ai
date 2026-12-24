# Attribution for claude-code-review.md

- Source: https://github.com/anthropics/claude-plugins-official/blob/c905cd8fec340e465dd66990b82b95b6e45db212/plugins/code-review/commands/code-review.md
- License: Apache-2.0 (same text as the `LICENSE` file at the root of this repo)
- Changes: removed the YAML front matter, the steps that post comments to
  GitHub (`--comment`, steps 8 and 9) and the closing notes on comment format.
  Added a header comment.

This is a separate file because the eval cache hashes every byte of
`claude-code-review.md`. Editing its header would invalidate the cached
results of the three `claude-review-*` variants.
