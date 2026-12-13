# spejder.cli

**Purpose:**
Thin CLI entry point: argparse, path resolution, subsystem init, then forward into `spejder.workflows`. No business logic; no separate `spejder.commands` package.

Accepted harvest: remaining commands and flags belong in these notes, not on the GitHub landing page — [ADR-0013](docs/adr/0013-operator-landing-page-vs-maintainer-notes.md).

**Init / paths (durable):**
- `COMMAND_INIT` maps commands to subsystems (`language_checker`, `translation`, `llm`). Unlisted commands skip pre-init.
- `serve-gui` inits language + translation only (no LLM preload; background sync loads GGUF lazily).
- Only `sync-user-skills` receives `args._llm` from `initialize_llm_or_exit`; other LLM commands validate at CLI then load in the workflow.
- `--quiet-model` affects CLI `verbose` only for `sync-user-skills`; other commands use workflow-level quiet flags.
- Relative args in `_RELATIVE_ARG_NAMES` resolve via `core.resolve_user_path()` (`SPEJDER_WORKSPACE` or cwd). `--model` is not resolved. Profile path for init hooks uses `_profile_path_from_args` so `summarize-file --path` is never treated as a profile.
- Career-alert list/disable/enable/promote commands are not in `COMMAND_INIT` (profile I/O + filesystem only) → `workflows.career_alert_artifacts`.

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
