# CCEF Connections

Reusable Python library providing unified connection management for CCEF data integrations. Connectors: Airtable (records, and webhooks separately), OpenAI/ChatGPT, Google Sheets (read, and a separate writer), Google Drive, BigQuery, Snowflake, HelpScout, Zendesk, Zoom, Action Network, Action Builder, Asana, CallHub, PTV, ROI CRM, ActBlue, Chariot, Stripe, PayPal, Shopify, Jotform Tables, Geocodio, SignUpGenius, Google Address Validation, GitHub, Hex, Civis Platform, Render, SFTP, Email (Resend), Graph Mail (send as a CC mailbox), Tatango (SMS), User Profile (Entra staff lookup via Power Automate). `_LAZY_IMPORTS` in `src/ccef_connections/__init__.py` is the authoritative list. Uses Civis-compatible {CREDENTIAL_NAME}_PASSWORD env var pattern.

## Tests, lint and releases

There is no project venv; the suite runs on the system Python 3.12, which has the package
installed editable with every extra but Snowflake:

```bash
python -m pytest -q                # about 15-30 seconds, every transport mocked
python -m ruff check src tests     # clean as of 0.42.0; keep it that way
```

**Some Civis jobs install this library unpinned from `master`, so a merge is a deploy.**
Keep changes backward compatible. A release is: `version` in `pyproject.toml` **and**
`__version__` in `src/ccef_connections/__init__.py`, a commit whose subject starts with the
version, and a pushed `vX.Y.Z` tag on `master` after the merge. There is no changelog file;
the commit message is the record. Contributors' PRs tend to bump only one of the two, and
several versions shipped untagged, so check both and `git tag` before pinning anything.

A new connector goes in both `_LAZY_IMPORTS` maps (top level and `connectors/`) and in the
README; `test_core.py::TestLazyImportRegistration` fails if a map is missed.

## Civis connector — the platform we run *on*

`CivisConnector` is the odd one out: every other connector reaches a system our
Civis jobs talk *to*, and this one talks to Civis itself. Consequences worth
knowing before touching it (all verified live 2026-08-20):

**The credential expires, and that is the normal end-state.** Civis caps API keys
at 30 days and offers no service-account path, so anything built on this
connector dies on a schedule. A 401 therefore means "expired" far more often than
"misconfigured", which is why `_raw` says so in the error text. Don't add 401 to a
retry predicate. `api_key_status()` reads the live `expiresAt` back from
`GET /users/{id}/api_keys` — use it rather than tracking the date in config.
Beware the two-key case: a long-lived account accumulates dead keys (the real
account had a 2020 one next to the live one), so the method considers only active,
unexpired keys, picks the soonest expiry, and sets `ambiguous` when it can't be
sure which key authenticated the request.

**`GET /jobs` is the cheap listing; `/scripts` is the expensive one.** Only
`/jobs` carries `schedule`, `state` and `lastRun` inline, so
`list_jobs(scheduled=True)` answers "what runs on Civis and did it work" in a
single request. Building the same picture from `/scripts` costs one GET per
script, and CC's own user has 666 of them against a **1000 request/hour** budget.
A full picture is `list_scheduled_jobs()` **plus** `list_workflows(scheduled=True)`
— a workflow carries the schedule and its member jobs usually don't.

**`limit` means items, not page size.** `_paginate` treats it as a total cap and
derives page size from it. This was a bug first: `list_runs(job, limit=3)`
returned all 30 runs of a daily job because `limit` was being passed straight
through as page size while pagination kept walking.

**Resource peaks are only on the container endpoint.** `/jobs/{id}/runs` returns
a minimal run object; `/scripts/containers/{id}/runs` adds `maxMemoryUsage` and
`maxCpuUsage`. That's `container_runs()` vs `list_runs()`, and the peaks are the
entire basis for sizing a dbt job — don't "simplify" the two into one.

**Run log `level` is a stream tag, not a severity.** Civis labels anything a
container wrote to stderr as `"error"`, and Python's `logging` writes INFO to
stderr, so a perfectly clean run's INFO lines all come back as errors. Judge a
run by its `state`. Any code that counts `level == "error"` to decide health is
wrong.

**Schedules fire in the owning account's timezone**, exposed as `timeZone` on the
object (CC's jobs: `America/New_York`). Not UTC, not a platform default. Always
render a schedule with its zone — `describe_schedule(sched, tz)` takes it for
exactly this reason. `describe_schedule` also handles the two forms that are easy
to miss: `scheduledRunsPerHour` (interval) and `scheduledDaysOfMonth` (monthly,
where `scheduledDays` is empty — that's how CC's "AN/AB Tables Monthly Audit"
went missing from the schedule rollup).

**Full CRUD, deliberately, on a platform we don't own.** This was an explicit
call by Rob, made knowing the key holds `manage` and the tenant is shared with 84
users across many TMC member orgs whose admins are TMC staff, not ours. So the
guardrails are conventions, not walls, and they matter:

- `is_mine(obj)` before any write — listing endpoints return neighbours' objects.
- `set_job_archived()` / `set_workflow_archived()` over `delete_container()`.
  Archiving is reversible and keeps run history; Civis itself deprecates DELETE
  on containers in favour of the archive endpoints.
- **Never PATCH `dockerCommand`.** Every CCEF job is GitHub-backed: Civis clones
  the project repo into `app/` and the body is `bash app/civis/<script>.sh`. The
  committed `.sh` is the real job — change behaviour by pushing, not by API.
- `clone_*` defaults all three clone flags to False, so a clone can't silently
  start running on the original's schedule.
- `test_civis.py::TestSurface::test_write_surface_is_pinned` pins the mutator
  inventory. It doesn't restrict what can be added; it means nobody widens the
  blast radius by accident.

**Stray-package trap.** An empty `civis/resources/` directory in a Python install
root makes `import civis` succeed as an empty namespace package —
`civis.APIClient` then raises `AttributeError`. This connector doesn't use the
official client at all, so it's immune, but that's the explanation when someone
else's script fails that way.

## Retry predicates: 429 only

Every service retry decorator in `core/retry.py` retries rate limiting (429). Two bounded
exceptions exist, each argued in a comment where it lives: transient 5xx from **gspread**
(0.13.0), and 502/503/504 on Action Network GET/PUT/DELETE, retried per request in the
connector (0.24.0). Don't generalize either. **Never put bare `Exception` in a retry
predicate** — it silently retries auth failures, 404s, non-idempotent writes, and bugs
in our own code, and because `reraise=True` still surfaces the right exception the only
symptom is unexplained slowness. Six decorators carried it until 2026-08-20; the suite
was spending tens of minutes in `time.sleep` and still passing.

**Also don't put our `ConnectionError` in a predicate.** It reads like "retry transient
network failures", but the `requests`-based connectors wrap BOTH a genuine transport
failure and any 4xx/5xx response in that one class, so retrying it means retrying 404s
and bad credentials. That's what PTV did until 0.10.0.

**OpenAI is the odd one.** The `openai` SDK does the retrying, not our decorator:
`openai.RateLimitError` is not our `RateLimitError`, so `retry_openai_operation` never
fires. OpenAI also reports exhausted quota and billing problems as HTTP 429, and the SDK
retried those too (three requests per call, bounded, not forever). Since 0.42.0 a response
hook in `connectors/openai.py` makes them fail on the first response, for any model from
`get_chat_model()`. The caller still sees `openai.RateLimitError`; check `.code` to tell
quota from rate.

Full rationale in the header comment of `core/retry.py`. Tests that exercise a decorated
retry path must patch `tenacity.nap.time.sleep`; `pytest-timeout` caps every test at 10s
to catch the ones that don't.

## Sheets connector — the read budget, and why batching is a connector concern

Sheets allows **60 read requests per MINUTE per user**, and "user" is the
service account, so every job running as `sheets-controllers@` shares one
bucket. That ceiling is reached by looping, not by volume.

**gspread caches no metadata.** `Spreadsheet.worksheets()` and
`Spreadsheet.worksheet(title)` each issue their own `spreadsheets.get`, and
`Spreadsheet.__init__` fetches the file's properties and throws the sheets array
away — so `get_all_values(id, tab)` costs **three** requests, and reading N tabs
of one workbook that way costs 3N. ep-syncs' nightly sheet intake went over the
ceiling on 2026-10-27 at 21 tabs across 9 files (72 requests), and the symptom
was not an error anyone would read: a 429 is recorded per-source as "refused",
which looks exactly like an empty tab.

**`get_workbook(spreadsheet_id, [tabs])` is the answer**: two metadata requests
plus one `values:batchGet`, so the cost is **3 per FILE** however many tabs are
read. It returns a `SheetsWorkbook` — title, timezone, **every** tab name (not
just the ones read, so a caller can notice a tab added or renamed without
reading it) and the values. `get_tabs_values()` is the values-only form and
delegates to it; use `get_workbook` whenever you also want the metadata, or you
pay for it twice. `get_all_values` is still right for a single tab.

Three rather than two is a floor, not an oversight: `open_by_key` fetches the
file's metadata and keeps only `properties`, discarding the sheets array, so the
tab list costs a second fetch for anything built on gspread's Spreadsheet.
Measured on ep-syncs' 21-tab/9-file registry: **72 requests → 27.**

A workbook's `timezone` is the file's own setting and is **not** always the zone
its timestamps are written in — an integration can write local wall-clock times
into a file nobody ever moved off GMT. Let a per-source override win over it.

Three things it handles that a hand-rolled batchGet usually doesn't:

- **A1 notation needs the title quoted.** `'Week 2'`, not `Week 2`, and an
  internal apostrophe doubles (`'Hawai''i'`). Most real tabs have a space in
  them, so an unquoted range is the default bug, not an edge case.
- **`fill_gaps([])` returns `[[]]`, not `[]`.** Raw `values.get` trims trailing
  empties and returns ragged rows, so matching `get_all_values()` means padding
  — but padding nothing yields one blank row, and a caller counting rows then
  sees 1 in an empty tab.
- **A short response is refused, not zipped.** The API answers in request order,
  so the mapping back to names is positional; silently zipping a short response
  would put one tab's values under another tab's name, and no caller could
  detect that.

Titles are resolved against the file's real tab list rather than trusted, so a
typo raises with the tab list instead of an opaque API 400 on a range.

## Zendesk connector — read by default, narrow writes

`ZendeskConnector` defaults to OAuth scope `read`. CCEF's Zendesk is a *shared*
instance — Campaigns lives inside IT's — so read and write are separated by
credential, not convention.

Writes exist but are deliberately narrow: tickets (`create_ticket`, `update_ticket`,
`create_many_tickets`) plus single-object config writes that back reviewed
config-as-code (`create_ticket_field`, `update_ticket_field`, `update_ticket_form`,
`create_trigger`, `update_trigger`). Every config mutation targets ONE object by an
explicit id the caller had to look up. **No deletes, and nothing bulk or reconciling**
for config — an enumerate-and-write-back helper would be one bug away from clobbering
IT's production helpdesk. That surface is pinned by
`test_zendesk.py::test_write_surface_is_an_explicit_allowlist`, so widening it takes a
deliberate test edit. Namespace policy stays in the calling project.

To write, request scope `ZENDESK_READ_WRITE_SCOPE` (`"read write"`), **not** `"write"`
— Zendesk issues a token for `"write"` alone and it then 403s on every call
complaining about missing `read` scope, because even a write reads the acting user
first. Note also that a ticket field's `required` / `visible_in_portal` properties are
GLOBAL to the field, not per-form.

Do not add token/basic auth: Zendesk is removing API tokens (creation blocked
2026-10-27, all tokens dead 2027-04-30). The rate budget is per-account and shared, so
the connector self-throttles (default 120 req/min, well under the ~400/min ceiling).

## Action Network connector — creating a message never sends it

`create_message()` only ever produces a **draft** — AN shows it as an email in
the UI, but nothing goes out. Delivering it is a separate call:
`send_message(id)` / `schedule_message(id, scheduled_start_date)`, which hit
AN's `send`/`schedule` helper endpoints. Those two, plus `update_message()`,
all arrived together in **0.16.0** (PR #3, Antione Fields) — before that the
connector could compose mail and had no way to send it. Verified against AN's
live API docs 2026-09-16; the Messages resource page doesn't document the
helpers, which is why they were missed for as long as they were.

**An empty `targets` list is the dangerous input, not a harmless one.**
Omitting `targets` makes AN target the FULL list, so a segment query that
resolved to nobody must never be passed through as `[]` — that turns "send to
these zero people" into "send to everyone." `create_message(targets=[])`
therefore raises `ValueError` rather than guessing; AN's handling of an
explicit empty array was never verified and this is not the thing to find out
by experiment. Targets are `{"href": "<query-url>"}`, **not** `{"type", "id"}`
— a stale test asserted the wrong shape for a while and the suite stayed green,
because `targets` is forwarded to AN untouched.

**The helpers answer success with an empty 200, not a 204.** `_request`
special-cased only 204, so a *successful* send raised a vendor
`JSONDecodeError` straight past the documented
`AuthenticationError`/`RateLimitError`/`ConnectionError` contract — and a caller
that retried the resulting error would double-send. Guarded since 0.16.0, with
the `>= 400` check ordered *above* the empty-body check so an empty 5xx still
raises. Generalize it: check whether a new endpoint returns a body at all
before routing it through a shared `_request`.

Both helpers require the message to already be `draft` with `total_targeted >
0`; call them only after targeting has finished computing (right after
create/update it's briefly `calculating`), or the call fails.
**`wait_for_targeting(id, timeout=300)`** (0.42.0) does that wait. It returns the
draft, and raises if the targets resolved to nobody, the message is no longer a
draft, or time runs out. Check `total_targeted` on what it returns before a real
send.

`schedule_message()` takes a timezone-aware `datetime` or an ISO string with `Z`
or an offset, and raises `ValueError` on a time with no zone (0.42.0): AN reads
the value as UTC, so a naive local time would send hours early.

`from_email`/`reply_to` are required by AN before either helper will accept the
message — the AN field name for sender is the reserved word `from`, hence the
`_email` suffix instead of a bare kwarg. AN rate-limits target/wrapper changes
to one POST/PUT every 30 seconds; the retry decorator waits out `Retry-After`
when it is longer than its own backoff, up to 60s (0.42.0).

**The live send path is unverified.** No real message is known to have gone
through `send_message()` or `schedule_message()` against a live AN account, and
`wait_for_targeting()` is built from AN's docs, not a live message. Rob cut
v0.16.0 knowing that, and the smoke test is his. Verify against a sandbox list before pointing a production
Civis job at it.

## PII / Data Handling

Row-level PII (names, emails, phones, street addresses, gift amounts) **never gets
committed to git** — repos here are org-visible via shared corpora and export pipelines.
Any directory that will receive raw dumps or query results gets gitignored BEFORE the
first file lands (allowlist known-clean file types; never enumerate known-bad files).
Committed derivatives must be masked or aggregated; fabricate example rows in docs.
Row-level people-data lives in access-controlled systems (BigQuery, ROI, Action Network,
shared Sheets) — point at it, don't copy it. Full policy: knowledge library entry
`pii-handling-policy` (`kl_get`).

## Agent Automation & Dispatch

Two different mechanisms. Picking the wrong one wastes the build:

- **Deterministic pipeline → Civis.** Plain Python/dbt ETL, no judgment; tracked in
  this project's `civis/SCHEDULED_SCRIPTS.md`.
- **Judgment pass → local scheduled agent, via a dispatch contract.** Anything whose
  correctness depends on a rubric, world knowledge, or a call a human would otherwise
  make. Subscription Claude Code **cannot be invoked from Civis at all** — no API-key
  path there uses the subscription — so "a Civis job that exercises judgment" is
  unbuildable, not merely discouraged. Don't start building one.

Agent-dispatchable work is governed by the **Dispatch Treaty** (ratified 2026-08-20,
in force since 2026-08-25; law: meta-project `docs/dispatch_treaty.md`). The
rob-assistant "tower" spawns headless agents at named task types that a project
declares in a committed contract. Live fleet status — who has declared what, and what
is actually granted — is the meta-project's generated `dispatch/roster.yaml`; don't
trust a count written in prose anywhere, including here.

**To make a task type in this project dispatchable:**

1. Write `.claude/dispatch.yaml` from the meta-project's `templates/dispatch.yaml`
   (one file, all of this project's task types). **Absence of that file means
   hands-off** — eligibility is declared, never inferred, and no stub is wanted for
   an interactive-only project.
2. Package the procedure itself as the runbook the contract points at — a skill at
   `.claude/skills/<name>/SKILL.md`, or a doc under `docs/`.
3. Confirm **git can see the contract.** A blanket `.claude/*` gitignore swallows it
   silently; add `!.claude/dispatch.yaml`. A contract git can't see does not exist.
4. Validate from the meta-project: `python sync_projects.py --check`, then
   `--dispatch-roster`.
5. **Stop there.** Tiers are dated grants that live only in the meta catalog
   (`projects_index.yaml`), and **only Rob grants one** — an agent proposes, never
   self-authorizes. An ungranted contract is the correct resting state: the roster
   computes `dispatchable: false` and nothing fires.

Do not register a Windows Task Scheduler job for an agent pass either — scheduled
fires go through the tower, or they earn no track record. Background and the
scheduler mechanics: knowledge library entries `dispatch-treaty-and-the-tower` and
`local-scheduled-claude-agents-task-scheduler-the-pattern-for-recurring-agentic-p`
(`kl_get`).
