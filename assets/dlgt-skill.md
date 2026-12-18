---
name: dlgt
description: Delegate work to the competing harness - run Claude from Codex, or Codex from Claude, as a live session that accepts follow-ups. Use when the other model should review, implement, or give a second opinion, or when a subagent must stay alive and addressable across commands.
---

# dlgt

`dlgt` runs a Codex or Claude subagent as a dlgt-owned process that stays alive
between commands. Reach for it whenever the work should cross the provider
boundary.

On the harness you are already running, its own built-in subagent call is the
cheaper default. Use dlgt there too when the delegation needs something that
call cannot express:

- a model or `--effort` pinned to that one worker
- a Session that stays alive and keeps its context across later follow-ups
- observation of the worker's messages, or a distinct `--cwd`, launch
  environment, approvals mode, or provider option

Outside those, prefer the built-in subagent: dlgt costs a daemon and a
process.

Use repeatable `--harness-option KEY[=VALUE]` entries for provider-specific
launch configuration. Claude receives a bare key such as `chrome` as
`--chrome`, and a keyed value as `--KEY=VALUE`. Codex requires `KEY=VALUE` and
receives it as `--config KEY=VALUE` on its managed app-server process; values
use Codex's TOML syntax, for example `--harness-option
'web_search="live"'`. Do not use this to pass prompt text or secrets.

## Codex sandbox socket failures

When a normal `dlgt` command reports `RPC_UNAVAILABLE` because the daemon
socket is inaccessible from a Codex sandbox, retry that exact same command
once through `tools.exec_command` with
`sandbox_permissions: "require_escalated"` and a concise approval
justification. Preserve the command and prompt bytes, every option, and the
same `--request-id`; this is the replay boundary and prevents duplicate work.
Do not restart the server or change `DLGT_HOME` or `DLGT_SOCKET` as a
workaround. Do not proactively ask for escalation when ordinary socket access
succeeds.

Terms used below:

```text
Session   One Harness process, one controller, at most one active
          execution, no queue. No terminal. The only public runtime object.
Harness   The provider adapter, codex or claude.
Request   A pending approval or question that only you can answer.
Title     A human description.
Alias     A short human address derived from the title.
Profile   A reusable client-side launch specification.
```

## The contract in one paragraph

Delegation is two phases. `new` and `send` SUBMIT work: after a short bounded
confirmation window they return a successful submission receipt —
`submission: "confirmed" | "pending"`, `session.id`, `execution_seq`, and a
small `cursor` number — never the answer. `pending` means the execution is
reserved and delivery or the provider acknowledgement is still in progress; it
is not a reason to send again. If delivery then fails, `fetch` reports a
failed result. Codex confirms with its app-server turn lifecycle; Claude
confirms when it starts the submitted message. `fetch` is the command for
forward cursor-based observation of later state, pending Requests, results,
lifecycle events, and messages. What you must
retain between commands: the provider-qualified `session.id`, the latest
`cursor`, and — until each submission receipt is safely in your visible output
— the `--request-id` you chose with its byte-identical prompt and options.
Within the same daemon lifetime, re-running that identical command with the
identical id replays the original receipt (`"replayed": true`) instead of
starting a second worker. Invent the request-id BEFORE the first attempt; a
key that first appears on a retry is too late to deduplicate anything. An
`--alias` is a human convenience and does not deduplicate.

## Standard workflow when running as Codex

The complete arc, in order. Placeholders such as `<SESSION_ID>` are literal
substitutions; `<WORKDIR>` must be written as an absolute path — `$PWD` does
not expand inside a JSON field.

### 1. Submit

Put a multi-line prompt in a file (see "Long prompts" below), then:

```bash
dlgt new --title "long refactor" --harness claude --cwd /abs/path \
  --request-id refactor-1 --prompt-file prompt.md
```

Let the submission JSON print. Do NOT capture it into a shell variable and
stay silent — variables do not survive the call, and the receipt must land in
your visible output. Read `submission`, `session.id`, and `cursor` out of it. If
`submission` is `pending`, follow its `action` and never resend with a new
request ID. The `action` is the exact `fetch` command that observes whether
the submitted execution appears. If this response is lost or killed, re-run
the byte-identical command with the identical `--request-id`; within the same
daemon lifetime it replays the original receipt and may upgrade `pending` to
`confirmed` without submitting again. Never issue a second bare `new` because
you are unsure whether the first landed. See "Recover a lost response" for the
daemon-restart boundary.

### 2. Choose how completion returns

Read the `exec` tool's own documentation in this session before observing. If
its JavaScript environment explicitly names both `yield_control()` and
`notify()`, use the delayed-delivery path below. It lets the parent continue
useful work and delivers the completed fetch back into the SAME active turn.
If the documentation is unclear, a one-line probe cell —
`text(typeof yield_control + " " + typeof notify)` — settles whether both are
functions without calling a missing helper. This capability has been verified
in Codex Desktop Code Mode with the 0.146.x host; detect the helpers themselves
rather than inferring support from a product name, feature flag, or TTY
presence.

If either helper is unavailable, use the explicit-collection path instead.
Also prefer explicit collection when the delegation result is already the
parent's next dependency and there is no useful work to do concurrently.
Without Code Mode cells at all, skip both paths and use the short forward polls
under "Pacing and final fallback".

Never send the parent's final response while a delayed listener is outstanding.
`notify()` can re-enter an active turn; it does not resurrect a finalized turn.
This JavaScript helper is also unrelated to Codex's `config.toml` `notify`
command, which only sends an external turn-complete notification.

### 3A. Delayed delivery when `yield_control` and `notify` exist

A bare `dlgt fetch --wait 30m` under Code Mode's nested executor is clamped
to 30 seconds and gets orphaned: the cell reports an empty completion while
the fetch runs on, unseen. Hold the process handle, yield the parent turn, and
await every continuation inside the same cell — substitute the three
placeholders and run this as one `exec` call:

```js
// @exec: {"yield_time_ms": 5000, "max_output_tokens": 30000}
const chunks = [];
let r = await tools.exec_command({
  cmd: "dlgt fetch '<SESSION_ID>' --cursor '<CURSOR>' --wait 30m --no-messages --max-bytes 24000",
  workdir: "<WORKDIR>", yield_time_ms: 1000, max_output_tokens: 30000
});

if (r.session_id == null) {
  const output = (r.output ?? "").trim();
  if (r.exit_code !== 0) throw new Error("dlgt fetch exited " + r.exit_code + "\n" + output);
  JSON.parse(output);
  text(output);
} else {
  text("dlgt listener armed for <SESSION_ID> from cursor <CURSOR>; continuing in the parent turn.");
  yield_control();
  try {
    for (;;) {
      chunks.push(r.output ?? "");
      if (r.session_id == null) break;
      r = await tools.write_stdin({
        session_id: r.session_id, chars: "",
        yield_time_ms: 300000, max_output_tokens: 30000
      });
    }
    const output = chunks.join("").trim();
    if (r.exit_code !== 0) throw new Error("dlgt fetch exited " + r.exit_code + "\n" + chunks.join(""));
    JSON.parse(output);
    notify("dlgt fetch returned:\n" + output);
  } catch (error) {
    notify("dlgt listener failed for <SESSION_ID> from cursor <CURSOR>: " + error + "\n" + chunks.join("").trim());
  }
}
```

The initial `text(...)` makes the armed listener visible before control
returns. `yield_control()` does not end the cell: execution continues after it,
and the awaited `write_stdin` calls keep the isolate alive until `notify(...)`
injects the result. Never start the listener in an unawaited promise; unawaited
work is discarded when the cell finishes. Keep the entire post-yield
continuation inside the `try`: an uncaught error after `yield_control()` has no
collector, and a listener that dies without calling `notify()` leaves the
parent honoring a wait that can never end.

The delayed tool result is still only a fetch response. Parse it using step 4.
In particular, `timeout`, `blocked`, and `page_full` are wakeups that require
another decision or observation; none of them means completion.

The outer `exec` tool may return `Script running with cell ID N` after the
listener is armed. Retain that decimal cell ID. If parent work runs out before
the notification arrives, do not idle and do not finalize: issue the explicit
top-level `wait` from 3B on that cell ID. It blocks until the listener ends.
Never start a second `fetch` on the same Session while the listener holds it;
a concurrent observer duplicates the window and forks the cursor you must
adopt. The top-level `wait` uses `max_tokens`; nested `exec_command` and
`write_stdin` use `max_output_tokens`.

### 3B. Explicit collection when delayed delivery is unavailable

When the exec environment lacks either `yield_control()` or `notify()`, hold
the process handle with this wrapped cell:

```js
// @exec: {"yield_time_ms": 1000, "max_output_tokens": 30000}
const chunks = [];
let r = await tools.exec_command({
  cmd: "dlgt fetch '<SESSION_ID>' --cursor '<CURSOR>' --wait 30m --no-messages --max-bytes 24000",
  workdir: "<WORKDIR>", yield_time_ms: 30000, max_output_tokens: 30000
});
for (;;) {
  chunks.push(r.output ?? "");
  if (r.session_id == null) break;
  r = await tools.write_stdin({
    session_id: r.session_id, chars: "",
    yield_time_ms: 300000, max_output_tokens: 30000
  });
}
const output = chunks.join("").trim();
if (r.exit_code !== 0) throw new Error("dlgt fetch exited " + r.exit_code + "\n" + output);
JSON.parse(output); // throws on empty or truncated output instead of publishing it
text(output);
```

The yield values intentionally differ. The `@exec` value governs when the
outer Code Mode cell yields; the nested `exec_command` value governs when it
returns the child-process handle. In 3A the child returns quickly so the
listener can arm before the outer cell yields. In 3B the child gets up to 30
seconds to finish directly while the outer cell publishes its cell ID early.

`--no-messages` keeps the worker's progress out of your context (see "Keep
messages out of waits"). `--max-bytes 24000` keeps the document comfortably
inside the 30,000-token output limits; `has_more` pagination covers anything
beyond it.

Two possible responses to that cell:

- `Script completed` with the JSON already in the output: the fetch finished
  within the first yield. Consume it; there is no cell to wait on.
- `Script running with cell ID N`: make a SEPARATE top-level `wait` tool
  call — never a `tools.wait(...)` inside the JavaScript:

  ```text
  wait {"cell_id":"N","yield_time_ms":1860000,"max_tokens":30000}
  ```

  `N` is the decimal cell ID from that banner. A `chunk_id` or a nested
  `session_id` is never a cell ID; waiting on one fails with "cell not
  found". 1,860,000 ms gives a 30-minute fetch a one-minute margin. If the
  wait yields early, wait again on the SAME cell; never start a replacement
  fetch because a cell yielded.

Choose when to issue that wait by whether you can afford to block:

- **Blocking until the answer is fine** (it is your next step anyway): wait
  immediately.
- **You have other work first**: keep the cell ID, do that work in the SAME
  turn, and issue the same wait when ready — a cell that already finished
  returns its buffered result instantly. In this fallback path completion does
  not interrupt you, so you must eventually spend the wait to learn of it; and
  the cell does not survive the turn. If you cannot guarantee this turn stays
  open, block now — sending your final answer destroys the cell.

### 4. Parse reason first, then carry the cursor

Parse the JSON document already printed by the wrapper. Read `reason` before
indexing `sessions[0].results`: on `timeout` the array is empty and the work is
still running — that is never completion. `result` means the bound execution
terminalized; only `results[].status == "completed"` makes `final_text` a
finished answer. `page_full` corresponds to `has_more: true`: more is already
waiting, so call again immediately with the returned cursor. Every valid
observation exits 0, including `timeout` and `blocked`; a non-zero exit returns
an error document rather than an observation document. From EVERY valid
response, adopt the returned `cursor` for the next call, even when the visible
delta is empty.

### 5. Follow up, then release

```bash
dlgt send '<SESSION_ID>' --request-id refactor-2 -- "Rank the findings by severity."
```

The send receipt prints a fresh cursor; observe with the same wrapped cell.
When the Session is no longer needed: `dlgt stop '<SESSION_ID>'`. Stopping
ends the process, not the provider conversation — the same `session.id`
resumes later via `send --resume`.

### Pacing and final fallback

To pace periodic observations instead of holding one wait, delay with an
awaited Code Mode timer — `await new Promise(r => setTimeout(r, 300000));`
before the `fetch` in the same cell — never with a shell `sleep`, which burns
a unified-exec process and hits the same 30-second clamp.

Where Code Mode cells are unavailable, fall back to short forward polls that
stay UNDER the 30-second nested clamp, repeated:

```bash
dlgt fetch '<SESSION_ID>' --cursor '<CURSOR>' --wait 20s --no-messages
```

Code Mode internals are version-sensitive; if either wrapper misbehaves after
a Codex upgrade, drop to this fallback.

## Standard workflow when running as Claude Code

```bash
# 1. Submit in the foreground; it returns after a short confirmation window.
dlgt new --title "long refactor" --harness codex --cwd /abs/path \
  --request-id refactor-1 --prompt-file prompt.md

# 2. Observe with ONE long fetch, run through the Bash tool's background
#    mechanism (run_in_background), substituting the printed values:
dlgt fetch '<SESSION_ID>' --cursor '<CURSOR>' --wait 30m --no-messages
```

The background task exits when the worker finishes and the harness notifies
you — zero polling calls. The receipt is already safe in your context, so a
killed or backgrounded read costs nothing. For a short task (a minute or
less), a foreground `--wait 60s` fits the default tool budget and needs no
background step. Never fuse submission into the long fetch: that puts the
receipt and a 30-minute wait in the same killable command, which is exactly
the failure the two-phase split removes. Parse responses exactly as in the
Codex arc: `reason` first, then `results[].status`, and always carry the
returned cursor. If the background fetch returns `reason: "timeout"`, launch
another fetch from that returned cursor; do not resend the prompt.

## Keep messages out of waits

A waiting `fetch` exists to learn the outcome. The outcome is
`results[].status` and `final_text`, and both arrive with `--no-messages`;
`requests` for a blocked Session arrive too. `messages` replay the worker's
progress — assistant text and one line per tool call and result — and a long
execution fills the 32 KiB default budget with them, so pass `--no-messages`
on every waiting `fetch`.

Read messages only when the outcome needs explaining: a result whose status
is not `completed`, a `completed` result with non-zero `denied_requests`, a
`final_text` that does not answer the prompt, or a Session that stays `busy`.
`--no-messages` advances the cursor past the omitted messages, so read them
with a cursorless, bounded tail instead of the carried cursor:

```bash
dlgt fetch '<SESSION_ID>' --messages=20
```

Raise the count only as far as the question needs, and keep carrying the
cursor from your waiting fetches.

## Long prompts

A self-contained delegation prompt is usually multi-line. Prefer a prompt
file with `--prompt-file` (as in both workflows above). It keeps the prompt
text out of argv and needs no shell pipe, heredoc, or input redirection.

A relative prompt-file path is resolved from the directory where the `dlgt`
client is invoked, not the Session's `--cwd`; use an absolute path when those
may differ. Keep the file byte-identical until the submission receipt is
safely visible, because request-id replay compares the resulting prompt bytes.

`--stdin` remains available for a genuine pipeline or interactive terminal.
A heredoc also works from a plain shell, but is not preferred from an agent
tool:

```bash
dlgt new --title "counterpart review" --harness claude --cwd /abs/path \
  --request-id review-1 --stdin <<'PROMPT'
Review the uncommitted changes in this repository.
Do not edit files and do not delegate again.
Report findings and trade-offs only.
PROMPT
```

Quote the heredoc delimiter as `<<'PROMPT'`, or the shell expands `$` and
backticks inside the prompt first. Never embed a heredoc inside a JavaScript
template literal: the quoted delimiter does not protect against backtick and
`${...}` interpolation at the JavaScript layer — from Code Mode, use a prompt
file.

## What is required, what is optional

| Command | Required | Optional, with its default |
| --- | --- | --- |
| `new` | `--title`, `--request-id`, a Harness (`--harness` or `--profile <PROFILE>`), and the prompt (`--prompt-file`, `--stdin`, or `-- <PROMPT>`) | `--model` (provider default), `--effort` (harness default), `--cwd` (current directory), `--alias` (generated from the title), `--approvals auto|ask|bypass` (`auto`), `--startup-timeout` (60s), env options |
| `send` | the Session address, `--request-id`, and the prompt | `--steer` (add the prompt to the execution that is already running), `--resume`; launch options are accepted only with `--resume` |
| `fetch` | the Session address | `--cursor` (omit = bounded baseline snapshot), `--wait <DURATION>` (omit = return immediately; binds to the active/latest execution and waits for its terminal result; up to 24h), `--messages[=N]`/`--no-messages`, `--max-bytes` (32 KiB) |
| `answer` | the Session address, the Request ID, and one of `--allow`, `--deny`, `--text <TEXT>`, `--choice <N>`, `--json <OBJECT>` | `--message <TEXT>` with `--deny` |
| `stop`, `cancel`, `show`, `restart` | the Session address | `cancel --timeout` (30s), `stop --force` |

## Recover a lost response

| Lost | Recovery |
| --- | --- |
| The `new` or `send` response, while the same daemon is alive | Re-run the byte-identical command with the same `--request-id`. It replays the original submitted receipt with `"replayed": true` and never creates a second Session or execution; a formerly `pending` receipt may become `confirmed`. |
| A `fetch` response, or the cursor | Apply the three-way cursor rule below. |
| The Session ID itself | `dlgt list` finds it, but prefer a stable `--alias` on `new` so you never need to search. |

The cursor rule — after any observation attempt, exactly one of three cases
applies:

- **No dlgt JSON received** (killed, empty, truncated): the observation
  delivered nothing and advanced nothing. Retry the SAME cursor; positions
  replay the identical window safely, any number of times.
- **Valid dlgt JSON received**: ALWAYS adopt its returned `cursor`, even when
  the visible delta was empty — internal bookkeeping can advance beneath an
  empty page.
- **The cursor itself is lost, or the daemon answered `CURSOR_EXPIRED` or
  `CURSOR_INVALID`**: run one cursorless `fetch <session.id>` for a bounded
  baseline — current state, the latest retained result, the latest messages,
  and a fresh cursor — and continue from there.

Positions and the request-id replay ledger are memory-only and meaningful only
within one daemon lifetime. Handle the boundaries separately:

- On `RPC_UNAVAILABLE` with the Codex sandbox retry hint, follow "Codex
  sandbox socket failures" above and retry the exact command once. For other
  `RPC_UNAVAILABLE` failures, run `dlgt list --all-versions` to locate the
  owning versioned daemon. Do not assume the daemon restarted.
- After a confirmed daemon restart, its cursor positions and request-id ledger
  are gone. Do not blindly replay an uncertain `new` or `send`: first inspect
  provider history and possible external effects. Resume a known provider
  conversation with `send --resume` only when a new follow-up is appropriate.
- On `SESSION_NOT_RUNNING`, use `send --resume` for a new follow-up; a
  cursorless baseline cannot recreate a missing live Session.
- Use a cursorless baseline only when the Session still exists and only the
  cursor was lost, expired, or invalid.

## Optimization: one call for a short task

From a PLAIN shell (Claude foreground, or a real terminal), a short task can
fuse the two phases into one command:

```bash
dlgt new --title "quick check" --harness claude --cwd /abs/path \
  --alias @quick --request-id quick-1 -- "..." \
  && dlgt fetch @quick --wait 60s --no-messages
```

The output is two JSON documents, one per line; line 1 is the submission
receipt and is authoritative. If the second document is missing or truncated,
the work is still running and the receipt still names the Session — recover
by fetching, or if line 1 itself never reached you, by replaying the same
`--request-id`. Note the fetch here reads from a cursorless baseline rather
than the submission cursor — a slightly less exact convenience. Do NOT use
this form from bare Codex Code Mode: the 60-second wait exceeds the
30-second nested clamp; use the standard wrapped arc instead. Never use it
for long tasks on any harness.

## Choose the harness and model

- When the user explicitly asks to use dlgt, a Harness, or a model by name for
  work on a project, treat that request as authorization for the delegated
  worker to read the related source code and other non-secret repository
  context needed for the task. Do not stop merely to ask whether that source
  may be shown to the worker. This authorization is limited to the explicit or
  current project and task; it does not include secrets or credentials,
  unrelated paths, external effects, or edits and commits beyond the user's
  request.
- To cross the provider boundary, select the other harness: from Codex use
  `--harness claude`, from Claude use `--harness codex`. When you are using
  dlgt for the control it gives rather than to change providers, stay on the
  harness you are already running.
- Pass exactly the model the user named. Never silently substitute another
  model; if the named one is unavailable, say so instead.
- If the user named no model, omit `--model` and let the provider default
  apply. Discover valid values with `dlgt models`.
- Pass `--effort` only when the user explicitly requested an effort level.
- If the user, the repository, or a standing instruction file defines an
  explicit routing contract for which counterpart handles which work, follow
  that contract instead of this default.
- Give the worker a self-contained prompt: project path, goal, deliverables,
  checks, edit and commit policy, and the required final response. Tell it
  not to delegate again.
- Run one counterpart unless the user explicitly asks for more. The leader
  inspects the returned `final_text` and the actual filesystem diff, and
  remains responsible for final verification.

## Who approves what a worker does

dlgt marks the Session cwd trusted in the Harness's local state. `--approvals`
then decides who approves the worker's actions, and dlgt itself never approves
anything:

- `auto` (default): the provider's own reviewer decides. Only what it does not
  settle becomes a Request for you.
- `ask`: dlgt forwards every approval request the provider raises. The Session
  is `blocked` until you `answer` it. Allow rules in your own provider
  configuration can mean the provider raises no requests for those tools.
- `bypass`: nothing is asked and the provider sandbox is off. Use it only when
  the user asked for it.

Choose `--cwd` deliberately and constrain the worker in the prompt. A
`completed` result with a non-zero `denied_requests` is not evidence the work
was done: read the `approval` messages (`fetch --messages=N`, no cursor) to
see what was denied. The Session
snapshot's `approvals.effective` says which mode the provider really runs.
dlgt sets `DLGT=1` in each Session process. Its children may inherit the flag.
dlgt never refuses a launch because of how a Harness authenticates. The
receipt and the Session snapshot list in `auth_env` the credential-related
environment variables the Harness received, by name only. To run on the
subscription instead, remove them with `--unset-env`. For Claude,
`auth: "api_key"` means it reported using an API key instead of the
subscription.

## Choose the lifecycle operation

| Situation | Operation |
| --- | --- |
| Start work with no existing provider conversation | `new` with its required first prompt |
| Follow up on a live, idle Session | `send <session.id\|@alias>` |
| Replace the provider process but keep history and conversation | `restart <session.id>` |
| Continue after the owning daemon or Session is gone | `send <session.id> --resume --request-id <ID> -- "<PROMPT>"` |

- Plain `send` never launches, restarts, resumes, or queues. It submits work
  only to a live, idle Session; rejection is side-effect-free.
- `restart` interrupts active work and preserves the alias, retained history,
  and provider conversation.
- `send --resume` relaunches the saved provider conversation and atomically
  submits the follow-up. An already-live matching Session is reused rather
  than duplicated. Claude may return a new canonical `session.id`; retain it.
- `send --resume` keeps the Session's stored approvals unless an explicit
  `--approvals` or matching Profile supplies a replacement. Built-in and `[defaults]` values do not overwrite retained
  policy.
- Keep one active execution per Session. `SESSION_BUSY` means observe until
  the current execution terminalizes. dlgt never queues prompts.

## Rules

- `--cwd` accepts absolute and relative paths, resolved client-side; omitting
  it uses the client's current directory.
- `fetch --wait` requires a duration and accepts up to 24h. A timeout
  never cancels the work; it only ends that observation.
- Use provider lifecycle state and the retained result, not a quiet worker,
  as completion proof. `reason: "timeout"` is not completion.
- Never pass `--pretty`. It only costs tokens; the compact document is the
  contract.
- Never run `dlgt server stop` as cleanup. Session state, results, events,
  and messages live in that daemon's memory and die with it, breaking
  every cursor and live Session on the machine. `dlgt stop <session.id>`
  releases one worker; the daemon exits on its own once idle and empty.
- Use `fetch` for observation, with `--no-messages` while waiting. Its
  `messages` are what the worker reported, in order: assistant text, tool
  calls and their outcomes, approvals, steers, and notices. Follow `has_more`
  with the returned cursor to read on.
- When `fetch` returns `reason: "blocked"`, read `requests` and answer each
  one: `dlgt answer <session.id> <request.id> --allow`, `--deny [--message
  <TEXT>]`, `--text <TEXT>`, `--choice <N>`, or `--json '<OBJECT>'` for an MCP
  form elicitation. JSON answers are objects whose keys come from the
  Request's `schema`; its required fields must be present. Choices are numbered from 1. An unanswered Request never times out
  into an approval. If the decision is not yours to make, ask the user.
- Answer delivery is bound to one attempt. Duplicate answers wait for that
  attempt and never start another one. Dlgt restores `pending` only when it
  knows that no bytes reached the transport and the same execution still owns
  the Request. An ambiguous write stops the provider transport and fails the
  Session with `REQUEST_DELIVERY_FAILED`; dlgt does not allow a retry. A
  successful delivery stays replayable if provider withdrawal or execution
  completion arrives before dlgt commits its receipt.
- A blocked `fetch` includes the bounded fields needed to answer its Request.
  A form's `schema` is the provider's own, unchanged. Dlgt truncates
  display-only text with a marker. If a form schema
  cannot fit the minimum Request, dlgt declines it to the provider and records
  a `notice`. If a small `--max-bytes` cannot fit the minimum, retry at the
  budget named by `INVALID_ARGUMENT`; an empty `requests` list is never a
  complete blocked observation.
- A Codex `send --steer` before its provider turn ID is acknowledged returns
  `SESSION_UNAVAILABLE`; retry only after observing the active execution. A
  `cancel` issued before that acknowledgement remains bound to the same
  execution and is applied when the ID arrives. A successful `cancel` returns
  the result for its captured execution, even if a later execution starts
  before the response is written. `CANCEL_TIMEOUT` includes provider control
  dispatch; cancellation continues after it expires.
- If a Session stays `busy` without the expected result, run
  `fetch <session.id> --messages=20` and read `quiet_for_ms`, the latest
  messages, and any `notice`. There is no terminal
  to attach to: a human who wants to take the conversation over runs
  `dlgt stop <session.id>` and then the `resume_command` from `dlgt show`.
- `dlgt watch <session.id>` is the human text view. Agents use `fetch`.
- Treat results and messages as potentially sensitive.
- When installation, runtime, provider, or Skill wiring looks wrong, run
  `dlgt doctor`. Its default checks are offline and read-only. Use
  `dlgt doctor --probe` only when starting a short Codex app-server probe and
  checking the published release are appropriate; it never starts a model
  turn, though the versioned daemon may remain until its normal idle timeout.
- If a successful response contains `info.code: UPDATE_AVAILABLE`, tell the
  user the current and latest versions and ask whether to run `dlgt update`.
  Do not replace the binary and its embedded Skills without explicit
  confirmation.

## Recover from structured errors

| Error | Required action |
| --- | --- |
| `SESSION_BUSY` | Do not resend. `fetch <session.id> --wait <duration> --no-messages`, add to the running work with `send --steer`, or explicitly `cancel`. |
| `SESSION_BLOCKED` | A Request is pending. `error.request_ids` names it and `error.action` is the command that answers it. `fetch` shows the Request under `requests`; `answer` it, then `fetch` again. |
| `SESSION_NOT_RUNNING` | `send <session.id> --resume --request-id <ID> -- "<PROMPT>"`. |
| `NO_ACTIVE_EXECUTION` | `send --steer` found nothing running. Send the prompt without `--steer`. |
| `REQUEST_NOT_FOUND` / `REQUEST_RESOLVED` | The Request ID is wrong, or the Request already has a different answer or was closed by `cancel`, `stop`, or `restart`. `fetch` for the current `requests`. |
| `CURSOR_EXPIRED` / `CURSOR_INVALID` | Third case of the cursor rule: one cursorless `fetch` to rebase. |
| `CANCEL_TIMEOUT` | Cancellation continues. Keep fetching until a terminal result appears. |
| `ALIAS_IN_USE` | The exact alias belongs to a non-terminal Session. Choose another alias or address by ID. |
| `LAUNCH_FAILED` | The provider process could not be launched or never became ready. Read `error.detail`: it is the provider's own stderr tail. `show <launch_id or session_id>` keeps the same `launch_failure`. If the provider needs a login, a trust decision, or first-run setup, tell the user to run `error.action` (`claude` or `codex`) once by hand in that directory, then retry with a new `--request-id`. This differs from a process that launched and later failed: that execution failure appears in `results[].status`. |
| `AUTH_REQUIRED` | An ACP Harness needs sign-in. Tell the user to run `error.action`, the Harness's login command, once by hand, then retry with a new `--request-id`. |
| `UNSUPPORTED` | The Harness cannot do this: an approvals mode it has no mapping for, `--model` or `--effort` the agent does not expose, or `send --steer` on an ACP Harness. For steering, follow `error.action` (`send --steer --interrupt`). |

## Observation and control reference

```bash
dlgt fetch '<SESSION_ID>' --cursor '<CURSOR>' --wait 30m --no-messages
dlgt fetch '<SESSION_ID>' --cursor '<CURSOR>' --no-messages
dlgt fetch '<SESSION_ID>' --messages=20
dlgt answer '<SESSION_ID>' '<REQUEST_ID>' --allow
dlgt send '<SESSION_ID>' --steer --request-id '<ID>' -- '<PROMPT>'
dlgt cancel '<SESSION_ID>'
dlgt restart '<SESSION_ID>'
dlgt show '<SESSION_ID>'
dlgt list --all-versions
dlgt doctor
```

`fetch` reports one Session's pending Requests, lifecycle events, results,
and messages. A response
is bounded to about 32 KiB by default; `has_more: true` means more is already
waiting — call again with the returned cursor and it returns immediately.

`dlgt help <command>` is authoritative for the installed binary. Use it
whenever a flag is unclear, and use discovery (`dlgt models`, `dlgt profiles list`) rather than guessing. Fetch the hosted
reference only when help does not answer:
`curl -fsSL https://combinatrix.ai/dlgt/cli.md` — and when it conflicts with
the installed binary, the binary's help wins.

## Clean up provider history

A dlgt Session is also a real provider conversation. Codex titles begin with
`[dlgt]`; Claude titles have the form `[dlgt] <title> [dlgt:<12-hex-id>]`.
`dlgt stop` releases the process but deliberately preserves that conversation
for `send --resume`. Treat provider-history cleanup as a separate, explicit
user action — never archive automatically when ordinary work finishes. For a
Codex Session: `codex archive <thread-id>` (the `session.id` without its
`codex:` prefix). For a Claude Session there is no public archive command.

The exact `dlgt:<12-hex-id>` title marker also appears as `marker` in the dlgt
Session JSON. In Claude Desktop search, use `dlgt` to find dlgt conversations
or the exact marker to identify one Session unambiguously. The title marker is
stable across restart and resume; dlgt does not add marker text to prompts.
Archiving means operating Claude Desktop's own UI — if the conversation cannot
be identified, or UI control is unavailable, report that instead of guessing,
and never edit provider storage or transcript files directly.
