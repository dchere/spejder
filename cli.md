# spejder.cli

**Purpose:**
Provides the "thin" command-line interface entry point for the application.

**API:**
- Parses `argparse` definitions for tasks like `process-inbox`, `report-links`, `serve-gui`, etc.
- Career-alert artifact commands (no LLM init): `list-career-alert-artifacts`, `disable-career-alert-artifact --id`, `enable-career-alert-artifact --id`, `promote-career-alert-artifact --id [--keep-overlay]` → `workflows.career_alert_artifacts`.

**Context:**
As part of the structural refactor, `cli.py` has been completely stripped of business logic. It handles solely formatting descriptions, reading arguments via standard argparse configuration, and forwarding invocations cleanly into `spejder.workflows`. There is no separate `spejder.commands` package — command handlers live as workflow functions.

**Init orchestration:**
`COMMAND_INIT` maps each command to required subsystems (`language_checker`, `translation`, `llm`). Commands not listed skip pre-init. `serve-gui` runs `language_checker` + `translation` init only (no LLM preload; background sync loads the GGUF lazily). Only `sync-user-skills` receives `args._llm` from `initialize_llm_or_exit` to avoid loading the model twice; the CLI releases the local instance (`del llm`) for other LLM commands so workflows load a single in-memory copy. Other LLM commands validate at the CLI layer and load their own instance in the workflow. `--quiet-model` affects CLI `verbose` only for `sync-user-skills`; `refresh-descriptions` and similar commands use workflow-level quiet flags. List/disable/enable/promote career-alert artifact commands are not in `COMMAND_INIT` (profile I/O + filesystem only).

**Paths:**
Relative args listed in `_RELATIVE_ARG_NAMES` are resolved via `core.resolve_user_path()` against `SPEJDER_WORKSPACE` or the current working directory. `--model` is not resolved (often an absolute GGUF path). Profile path for init hooks uses `_profile_path_from_args(cmd_name, args)` so `summarize-file --path` (input file) is never mistaken for a profile.

Accepted harvest: remaining commands and flags belong in these notes, not on the GitHub landing page — [ADR-0013](docs/adr/0013-operator-landing-page-vs-maintainer-notes.md).

**Operator commands and flags** (landing page routes here; remaining flags stay off README):

Install / invoke from the clone (repo root is the project folder):

```bash
python3 -m cli ...
# python3 -m spejder.cli ...  # nested: parent of spejder/
export SPEJDER_WORKSPACE=/path/to/my-project   # optional override
```

Examples below use `python3 -m cli` (same as the landing-page Quick start).

### `process-inbox`

Parse inbox, ingest, score, descriptions, skill-pattern learning, skill hygiene, profile keyword learning, empty-company prune, optional IT-DAY portal, write dashboard.

```bash
python3 -m cli process-inbox --profile ./profile.json --model ./models/model.gguf
```

Options: `--inbox`, `--db`, `--profile`, `--model`, `--report-dir`, `--limit`, `--max-tokens`, `--max-input-chars`, `--prune-irrelevant`, `--verbose`.

### `serve-gui`

Serve `report.html` and the feedback API (rebuilds dashboard on start, then background sync).

```bash
python3 -m cli serve-gui --profile ./profile.json
```

Options: `--report-dir`, `--db`, `--profile`, `--host`, `--port`, `--no-open`, `--verbose`.

### `sync-user-skills`

Extract skills from a CV into `user_skills` (same path as Skills tab **Sync from CV**).

```bash
python3 -m cli sync-user-skills --profile ./profile.json --cv ./CV --model ./models/model.gguf
```

Options: `--profile`, `--db`, `--model`, `--cv`, `--limit`, `--max-chars`, `--replace`, `--quiet-model`.

### `cleanup-skills`

Block structurally noisy skills (empty, malformed, pronoun fragments, >4 tokens, repeated single letters). Protects seed/user skills. Adds to `blocked_skills` / bad cloud. Separate from automatic retention (unflagged DB skills older than 90 days with Job share &lt; 0.1% are deleted without teaching).

```bash
python3 -m cli cleanup-skills --profile ./profile.json --db ./jobs.db
```

Options: `--profile`, `--db`, `--limit`, `--dry-run`.

### `dedupe-jobs`

Company+title dedupe across all sources (also runs during GUI sync after ingest).

```bash
python3 -m cli dedupe-jobs --profile ./profile.json --db ./jobs.db
```

### `refresh-descriptions`

Regenerate descriptions (and skill tags) without re-ingesting.

```bash
python3 -m cli refresh-descriptions --profile ./profile.json --model ./models/model.gguf --category relevant --limit 20
```

Options: `--profile`, `--db`, `--model`, `--source`, `--category`, `--link`, `--job-id`, `--limit`, `--overwrite`, `--allow-empty`, `--quiet-model`, `--report-dir`.

### `init-profile`

```bash
python3 -m cli init-profile --path ./profile.json
```

Options: `--force`.

### Career-alert artifacts

```bash
python3 -m cli list-career-alert-artifacts --profile ./profile.json
python3 -m cli disable-career-alert-artifact --id jobs2web_danfoss --profile ./profile.json
python3 -m cli enable-career-alert-artifact --id jobs2web_danfoss --profile ./profile.json
python3 -m cli promote-career-alert-artifact --id synth_example_host_abc123 --profile ./profile.json
```

Overlay dir, disable list, and promote semantics: [`jobs/parsing/artifacts.md`](jobs/parsing/artifacts.md).

### Other

- `report-links ./inbox` — frequent links in parsed files
- `summarize-file` / `summarize-folder` — local-model summaries (`--model`, optional `--verbose-model`)
- `render-html` — JSONL → simple HTML page
