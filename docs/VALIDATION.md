# Validation checklist

## Automated (agent/CI)

```bash
ruff check src tests
ruff format --check src tests
pytest -q
```

Coverage includes:

- Mock end-to-end ingest through review, export, and CSV upload
- USDA grounder fakes, Bedrock helper/preprocess tests
- Google Drive source mocks
- MFP mapper/uploader tests
- Review gate and scope filtering

## Credential-gated smoke tests

Create a local `.env.test` (do not commit):

```bash
AWS_PROFILE=nutrition-diary-test
ND_RECOGNIZER=bedrock
ND_BEDROCK_REGION=us-east-1
ND_MAX_SPEND_PER_RUN=1.00
ND_USDA_API_KEY=...
ND_GDRIVE_CREDENTIALS_PATH=/absolute/path/to/oauth-client.json
ND_GDRIVE_TEST_FOLDER_ID=...
ND_MFP_MODE=csv
ND_TEST_PHOTOS_DIR=/absolute/path/to/meal_photos
```

Load and run:

```bash
set -a; source .env.test; set +a
nd ingest --source local --path "$ND_TEST_PHOTOS_DIR" --since 2026-01-01
nd review list
nd stage export --target csv
nd upload --target mfp
```

Optional live checks (human approval recommended):

- Bedrock recognition quality on real meal photos
- USDA match quality for composite dish names
- Google Drive OAuth on a safe test folder
- MFP CSV import in the target app
- `ND_MFP_MODE=live` session validation with `ND_MFP_COOKIE_PATH`

## Human-required validation

- Portion size estimates from photos (subjective accuracy)
- Grounded nutrition plausibility for mixed dishes
- MFP/CSV import field mapping in the target application
