# Managers

**Purpose:**
Higher-level services coordinating config, HTML rendering, and language tooling.

**Modules:**
- `profile_manager.py` / `profile_manager.md` — profile defaults and persistence
- `profile_editor.py` / `profile_editor_fields.py` / `profile_editor.md` — dashboard Profile panel metadata, validation, and save+reload helpers
- `dashboard_manager.py` / `dashboard_skills_table.py` / `dashboard_companies_table.py` / `dashboard_cards.py` / `dashboard_card_place.py` / `dashboard_manager.md` — interactive HTML dashboard generation (Edited today / Applied / Interview / Stopped panels; soft-hide via per-card Hidden + Show hidden on main; live company-feedback pre-fill via `data-company-feedback` and `ensureCompanyFeedbackUI`; Skills tab in `dashboard_skills_table.py`; Companies tab Promote/Avoid/stage-count columns + client sort in `dashboard_companies_table.py`; unknown-place job cards get place-only **Edit place** via `dashboard_card_place.py`)
- `language_manager/` / `language_manager.md` — detection, translation, title normalization
  - `detection.py` — FastText Danish and Ukrainian detection (`translation_source_language`)
  - `engines.py` — MarianMT / ctranslate2 runtime
  - `initialization.py` — CLI init hooks
  - `text_translation.py` — body translation
  - `titles.py` — title translation and compare keys
  - `utils.py` — shared init helpers

**Architectural rule (`No monoliths`):**
No file should exceed 300 lines. Split into domain-specific modules and update this file when adding submodules.
