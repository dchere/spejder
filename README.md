<p align="center">
<img src="static/brand-illustration.png" alt="" width="360">
</p>

# spejder

Local CLI for parsing job emails (`.eml`), scoring relevance from a profile, and triaging in a browser.

## Writing

Posts about Spejder:

- LinkedIn:
  1. [What it is for](https://lnkd.in/p/egJnafMd)
  2. [Checkboxes on a position tile](https://lnkd.in/p/ev8zR9BU)
  3. [Relevant vs not relevant](https://lnkd.in/p/eyh_pVp4)
  4. [Skills on tiles and the Skills tab](https://lnkd.in/p/ee8Qntfj)
  5. [Applied pipeline](https://lnkd.in/p/e6R72BD7)
  6. [Companies tab and duplicates](https://lnkd.in/p/epd4JUSz)
  7. [Silent UI updates](https://lnkd.in/p/eT7-cFfa)
- [Even more wordy on Medium](https://medium.com/@dcherepakha/list/spejder-en-a-jobhunt-scout-965b3cbc0a65) (full list)

## Quick start

Clone this repo and use that folder as the project directory. Python 3.10+, a virtual environment, and one install:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
mkdir -p inbox outbox
python3 -m cli init-profile --path ./profile.json
# drop .eml job mail into ./inbox
python3 -m cli process-inbox --profile ./profile.json
python3 -m cli serve-gui --profile ./profile.json
```

Open `http://127.0.0.1:8765/report.html`. If the package is nested inside a larger project folder, run from that parent with `pip install -r spejder/requirements.txt` and `python3 -m spejder.cli`. Remaining commands: [CLI notes](cli.md). Optional local GGUF: [llm.md](llm.md).

## Dashboard

One screen of tabs and a toolbar. Tabs: Relevant, Not relevant, Applied, Interview, Stopped, Skills, Companies, Places, Edited today, plus Portrait and Profile. Toolbar: Portrait, Regenerate report, Profile, Sync inbox, Enough for today.

Triage is Relevant / Not relevant for unviewed jobs. Apply is Applied / Interview / Stopped. Skills is the Skills tab (Have / Want / Pass, Block / Delete, Sync from CV). Companies is the Companies tab (catalog list and company pages). Places is the Places tab (organic place catalog and place pages).

Dashboard internals: [dashboard notes](workflows/dashboard.md).

## Your files

- `profile.json` — keywords, paths, scoring
- `jobs.db` — stored positions
- `inbox/` — drop `.eml` files here
- `outbox/` — `report.html` and generated output
