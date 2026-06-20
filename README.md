# Nutrition Diary

Stage-by-stage pipeline that turns meal photos into structured diary entries, with review before publish.

## Install

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Optional extras:

- `pip install -e ".[aws]"` — Bedrock recognition
- `pip install -e ".[heic]"` — HEIC photo support
- `pip install -e ".[gdrive]"` — Google Drive source
- `pip install -e ".[mfp]"` — MyFitnessPal session validation (CSV export works without it)

## Quickstart (local filesystem, mock recognition)

```bash
# Ingest from a directory of images
nd ingest --source local --path /path/to/photos --since 2026-01-01 --dump

# Review entries that need attention
nd review list
nd review approve <entry_id>

# Export approved entries and upload to CSV
nd stage export --target csv
nd upload --target csv

# MyFitnessPal-compatible CSV (manual import)
nd upload --target mfp

# Show per-stage progress
nd status
```

## Google Drive ingest

```bash
export ND_GDRIVE_CREDENTIALS_PATH=/path/to/oauth-client.json
nd ingest --source gdrive --path <folder_id> --since 2026-01-01
```

On first run, complete the browser OAuth flow; token is stored at `data/gdrive_token.json`.

## Live recognition and grounding

```bash
export ND_RECOGNIZER=bedrock
export AWS_PROFILE=your-profile
export ND_USDA_API_KEY=your-key

nd ingest --source local --path /path/to/photos
nd review list
```

## Data locations

- `data/nutrition.db` — SQLite state store (stages, review, cache, upload queue)
- `data/exports/` — canonical JSONL exports (approved entries only)
- `data/csv_exports/` — generic CSV upload target output
- `data/mfp_imports/` — MyFitnessPal-compatible CSV output
- `data/stages/<stage>/` — optional per-item JSON dumps (`--dump`)

## Review gate

Entries are auto-approved only when confidence and nutrition validation pass. Common review triggers:

- Missing USDA nutrition
- Low LLM or grounding confidence
- Calorie sanity failures
- Not-food photos in a meal cluster

Use `nd review list`, `nd review approve <entry_id>`, and `nd review reject <entry_id>`.

## Validation

See [docs/VALIDATION.md](docs/VALIDATION.md) for automated vs manual verification steps and credential setup.
