# Take-home: live call center dashboard

**Time-box:** 2 hours of build time. **Submit within:** 72 hours of receiving this.
**Tools:** anything. AI coding tools are expected, not just allowed.
**Cost to you:** zero. Everything here fits in free tiers.

## What we are looking for

AI makes it cheap to produce code. We want to see what you do with that leverage in two hours: what you choose to build, how it holds together, whether it runs in production, and whether you understand what you shipped. If you move forward, you will walk us through it live and change it in front of us.

You may not finish everything on this page. Deciding what to cut is part of the assignment.

## The problem

A telephony vendor sends your service a stream of webhook events about calls and agents. Build a service that ingests them and a dashboard that shows a supervisor what is happening right now.

The vendor is the simulator in `simulator/sim.mjs`. Like real vendors, it is not always well behaved: events can arrive twice, late, or out of order, and not every request is genuine.

The simulator you have covers part of what we test. We also run checks you do not have. Every rule they enforce is written in this document, so read the contracts closely, and build this as a service you would be willing to run in production.

## What to build

### Core

1. **Webhook endpoint** that receives events (contract below).
2. **Live dashboard** in the browser, updating without a refresh:
   - Calls waiting, with how long each has waited
   - Agents and their current status
   - The metrics from the stats contract
   - Recent calls with their outcome
3. **Stats endpoint** (contract below). We check it automatically.
4. **Deployed** to a public URL that the simulator can reach.

### Extensions (pick what shows your strengths)

- Dashboard recovers correctly after the browser loses connection
- Run selector or history view
- Alert when service level drops below a threshold
- Tests, CI, logging, error tracking
- One AI feature of your choice

### Expectations by level

| Level | We expect |
|---|---|
| SDE 2 | Core works end to end, deployed, every `clean` check passes, code is clean and explainable. |
| SDE 3 | The above, plus every `messy` check passes, and a good share of the checks you have not seen. Failures are handled deliberately. |
| SDE 4 | The above, plus nearly all of the checks you have not seen, and the design doc takes this to 10,000 customer accounts at 5,000 events per second. |

## Webhook contract

The simulator sends `POST` to the URL you give it, with a JSON body:

```json
{
  "event_id": "clean-1-abc-e12",
  "run_id": "clean-1-abc",
  "type": "call.answered",
  "occurred_at": "2026-01-15T23:52:07.000Z",
  "call_id": "clean-1-abc-c3",
  "agent_id": "a2",
  "data": {}
}
```

| Type | Fields | Meaning |
|---|---|---|
| `call.queued` | `call_id`, `data.from`, `data.queue` | Caller entered the queue |
| `call.ringing` | `call_id`, `agent_id` | Call offered to an agent. Not always sent. |
| `call.answered` | `call_id`, `agent_id` | Agent picked up |
| `call.ended` | `call_id`, `data.reason` | `completed` or `abandoned` (caller hung up before answer) |
| `agent.status_changed` | `agent_id`, `data.status`, `data.name` | `available`, `on_call`, `break`, `offline` |

Rules:

- `occurred_at` is when it happened at the vendor. It is not when you received it.
- The simulator replays about ten minutes of call activity in a few seconds, so `occurred_at` runs on a simulated clock, not the wall clock. For "how long has this call waited", treat the latest `occurred_at` you have seen in the run as the current time.
- `event_id` identifies an event. The same event may be delivered more than once.
- `run_id` groups everything from one simulator run: its calls and its agents. Agent ids are unique to a run.
- **Signature:** header `X-Signature: sha256=<hex>`, an HMAC-SHA256 of the raw request body using your shared secret. Reject a wrong signature with `401` and do not store the event.
- **Responses:** `2xx` means received. Malformed bodies (invalid JSON, missing required fields, unparseable `occurred_at`) get `400` and are not stored. Event types you do not know get `2xx` and are ignored.
- The simulator waits 3 seconds for a response, then retries up to 3 times.

## Stats contract

`GET /api/stats?run_id=<run_id>` returns JSON:

```json
{
  "total_calls": 40,
  "answered": 30,
  "abandoned": 7,
  "in_progress": 4,
  "waiting": 3,
  "avg_wait_seconds": 24.4,
  "sla_percent": 37.8,
  "agents": { "available": 3, "on_call": 4, "break": 1, "offline": 0 }
}
```

| Metric | Definition |
|---|---|
| `total_calls` | Distinct calls in the run |
| `answered` | Calls that were answered, whether or not they have ended |
| `abandoned` | Calls that ended with reason `abandoned` without being answered |
| `in_progress` | Answered and not yet ended |
| `waiting` | Not answered and not ended |
| `avg_wait_seconds` | Mean of (answered time minus queued time) over answered calls, 1 decimal |
| `sla_percent` | Answered calls that waited 20 seconds or less, divided by (answered + abandoned), times 100, 1 decimal |
| `agents` | Number of agents in the run by current status. An agent's current status is its `agent.status_changed` event with the latest `occurred_at`. Agents that never sent a status event are not counted. |

Details that matter:

- A run with no events returns all zeros, not an error.
- When there is nothing to divide by, `avg_wait_seconds` and `sla_percent` are `0`.
- If a call's `call.queued` never arrives, the call still counts in `total_calls` and in `answered` or `abandoned`. It has no wait time: leave it out of `avg_wait_seconds` and treat it as outside the 20 seconds for `sla_percent`.
- Counts must match exactly. The two decimals may differ by up to 0.5.

## Running the simulator

Needs Node 18 or newer. No install step.

```bash
node simulator/sim.mjs --url https://your-app.example.com/webhooks/calls --secret your-secret --pack clean
```

The simulator runs a list of named checks. Each check is a small run with its own `run_id` that tests one behaviour, so a failure tells you what to look at.

```bash
node simulator/sim.mjs --list
```

| Pack | Checks |
|---|---|
| `clean` | `baseline`, `open_calls`, `skipped_ringing`, `agent_statuses`, `empty_run` |
| `messy` | `duplicates`, `out_of_order`, `late_after_end`, `sla_boundary`, `unannounced_agent` |

Options:

- `--pack clean|messy|all`. Start with `clean`.
- `--check <name>` runs a single check.
- `--seed <n>` changes the data. We review with a seed you have not seen.
- `--rate <n>` requests per second. Use a low number such as `3` to watch your dashboard update.
- `--stats-url <url>` if your stats endpoint is on a different host.
- `--dry-run` prints the expected numbers without sending anything.

It prints a JSON report to standard output and a one-line verdict per check to standard error, and exits non-zero if any check fails.

Free hosts sleep. If your host drops the first request while waking up, the simulator retries. How your service copes is up to you.

## What to submit

Reply to the assignment email with:

1. **Repository link.** Keep your real commit history. Do not squash to one commit.
2. **Live dashboard URL, webhook URL, and the shared secret.** Put the secret in the email, never in the repository.
3. **Screen recording**, 3 minutes maximum, showing the dashboard during a simulator run.

The repository must contain:

### `README.md`: run instructions

We will clone your repository onto a clean machine and follow your README exactly as written, typing nothing that is not in it. Then we run the simulator against that local copy as well as your deployment. Instructions that do not work cost you as much as code that does not work.

Include:

- **Prerequisites** with versions (for example Node 22, Python 3.12, Docker).
- **Setup and start commands**, in order, copy-pasteable. Target: five commands or fewer from clone to running.
- **Environment variables:** commit a `.env.example` listing every variable with a safe sample value. Name the variable that holds the webhook secret.
- **Local URLs:** where the webhook, the stats endpoint, and the dashboard are once it is running.
- **How to run your tests**, if you wrote any.
- **Time spent**, honestly.

It must run locally without us creating any account. If production uses a hosted database, local must work with a local one (SQLite, or a `docker compose` file).

### `DESIGN.md` (1 to 2 pages)

- High-level design: components and data flow, one diagram
- Low-level design: data model, call state handling, how duplicates and ordering are dealt with
- Three trade-offs you made and why
- What you cut, known bugs, and what you would do with two more days

### `transcripts/`: your AI sessions

Full, unedited exports of every AI session you used for this assignment: coding agents, IDE assistants, and chat tools alike.

- One file per session, as Markdown, text, or JSON, named in order (`01-claude-code.md`, `02-chatgpt.md`).
- Both sides of the conversation: your prompts and the AI's replies. Keep timestamps if your tool exports them.
- Redact secrets only. Do not tidy, trim, or summarize.
- If a tool cannot export, paste the conversation into a file and say so at the top.
- If you used no AI for some part, say which part in `AI_NOTES.md`.

We read these to understand how you work with AI: how you plan, what context you give, how you check its output, and where you overrule it. There is no penalty for heavy AI use, and none for a messy session. Missing or edited transcripts disqualify the submission.

### `AI_NOTES.md` (half a page)

- Which AI tools you used, and for what
- Two places where the AI was wrong or you overrode it, and why
- One part of the code you wrote or rewrote yourself

## Rules

- No secrets in the repository.
- Free tiers only.
- Keep the deployment running for 10 days after you submit.
- If you go over two hours, say so in the README. We value an honest number over a small one.

## How we evaluate

Two parts, reported separately:

- **Measured:** does it run from your instructions; how many checks pass, locally and on your deployment, including the ones you have not seen; does the dashboard behave correctly in a browser; are the deliverables complete.
- **Judged:** scope decisions, code structure, design, operations, security, and how you used AI.

An AI assistant helps with the review. A person makes every decision.

## What happens next

We run the simulator against your deployment and review the repository. Strong submissions move to a 60-minute session: you demo it, walk us through the code and design, and extend it live with the same tools you used here.
