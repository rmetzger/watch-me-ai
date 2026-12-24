## Ticket and design

The prompt includes the PR's Jira ticket and, if it names one, the FLIP. Use them to judge
whether the change solves the right problem in the agreed way.

- A confirmed difference from the ticket or FLIP is a finding even if the code runs: `MAJOR`
  if the reported problem remains, or if public API, SQL, config options or documented
  semantics differ from the design, otherwise `MINOR`. Quote the requirement in the comment
  and say where it is from.
- It is not a finding if the PR implements one part of a FLIP and doesn't claim the rest, or
  if the description, a ticket comment or the code explains the difference.
- Tickets and FLIPs can be wrong or outdated. If one contradicts the existing code, check the
  code before you side with the document.
- Don't retell the ticket in the review.
