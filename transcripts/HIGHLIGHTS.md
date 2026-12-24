# Transcript highlights

A reading guide to the full, unedited transcripts in this folder. Nothing here
replaces them; each item names the file to open and a phrase to search for
(the JSONL is plain text, so `grep -n "<phrase>" <file>` finds the spot).

`01-claude-code-main.jsonl` is the session I drove. It planned the work and
dispatched the subagent sessions (`02`+), one implementer and one or more
reviewers per task.

## Where I set direction

| # | What I decided | Search in `01-claude-code-main.jsonl` |
|---|---|---|
| 1 | The brief: SDE4-level design, contract-first, TDD with 100% unit coverage, configurable auth, async ingest that never wastes time, real-time dashboard, design doc + Excalidraw first. | `lets first make an excaildraw` |
| 2 | Checked where the AI's "key contract rules" came from before building on them. | `where did you get this from` |
| 3 | Questioned the store choice and asked for alternatives and write-optimised options before agreeing to Postgres + group commit. | `why postgres? what are other options` |
| 4 | Approved the design: no `main` coverage, Render for hosting. | `excluding main is fine` |
| 5 | Chose subagent-driven execution, then moved every subagent to Opus. | `subagent driven`, `go for opus only` |
| 6 | Asked what the assignment actually expects for Docker, then replaced testcontainers with the compose Postgres. | `how does the assignment expect`, `switch to compose postgres` |
| 7 | Told it to work continuously without check-ins. | `don't stop between tasks` |
| 8 | Questioned the low SLA to rule out a bug (it is the simulator's data). | `why is sla not being met` |
| 9 | Asked for a separate scale simulator that does not touch the provided one. | `simulator that shows scale` |
| 10 | Questioned an odd route, then had it replaced with exact static paths. | `whats the GET /webhooks/calls for`, `make the cleaner fix` |
| 11 | Had the unreadable Mermaid diagram replaced by one readable SVG from the Excalidraw source. | `remove the 4. Architecture diagram` |
| 12 | Confirmed the deployment requirement, then simplified it to Render web service + Render Postgres. | `hard requriement to deploy`, `switch to render postgres` |
| 13 | Merged to `main` with full history, no PR. | `just merge to main` |

## Where review caught the AI's mistakes

| What was wrong | Caught in | Fixed in |
|---|---|---|
| The planned merge rule "set only if empty" depended on arrival order; a property test over shuffled, duplicated events failed and the rule changed to "earliest event wins". | `13-subagent-implement-task-5-domain-stats.jsonl` (search `seed 4`) | same session; ruling logged in `01` (search `Task 5 concerns`) |
| Strings with `\u0000` or lone surrogates passed JSON decoding but Postgres rejects them, so one such event would fail its whole batch forever. | `16-subagent-review-task-6-spec-quality.jsonl` | `15-…stores.jsonl` fix round, verified in `18-…re-review-task-6-fix-round-1.jsonl` |
| The live hub could start overlapping loads per run with no timeout, piling up goroutines on a slow database. | `27-subagent-review-task-10-spec-quality.jsonl` | verified in `29-…re-review-task-10-fix-round-1.jsonl` |
| An open dashboard stream held graceful shutdown past Docker's stop timeout. | `32-subagent-review-task-12-spec-quality.jsonl` | verified in `34-…re-review-task-12-fix-round-1.jsonl` (stop now 0.14 s) |
| The load test showed projection backlog draining at only 500 events/s (135 s to catch up after a 2000-run burst). | `38-subagent-implement-task-15-scale-load-test.jsonl` | `40-subagent-implement-fix-batch-f3.jsonl` (drain + async projection commit: 15–17 s) |
| Deployment risks: cross-region database latency and the pooled connection string breaking LISTEN. | `42-subagent-final-whole-branch-review.jsonl` | `43-…final-fix-wave-docs.jsonl`, verified in `44-…re-review-final-fix-wave.jsonl`; later removed entirely by moving to Render Postgres (item 12) |

## How the work was checked

Every task had an Opus review (spec compliance and code quality) before the next
one started, with scoped re-reviews after each fix round, and one whole-branch
review at the end (`42`). Rulings made on my behalf during the run are listed in
`01` (search `Rulings I made` / `Decisions I made for you`).
