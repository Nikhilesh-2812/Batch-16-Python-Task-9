# Batch 16 - Task 9: Social Comments Ingestion (YouTube Data API v3)

Pulls 50-100 public comments from one YouTube video, saves the raw API payload,
cleans and validates the text, quarantines unusable rows, adds text features and
loads `stg_social_comments` in PostgreSQL with a reconciliation audit.

## Track chosen
Track A (YouTube Data API v3). Track B (IMDb with Selenium) is not built: IMDb's
terms do not allow automated scraping.

## Setup
1. `pip install -r requirements.txt`
2. Copy `config/settings.example.ini` to `config/settings.ini` and fill in the DB password.
3. Run `python src/ingest_social_comments.py`

## Two ways to run
- **Offline sample (default in the local settings.ini):** `offline_sample_file` points to
  `data/sample/sample_youtube_comments.json` (synthetic comments in the real API response
  shape). No key or internet needed.
- **Live API:** blank the `offline_sample_file` line, set `youtube_api_key` and `target_id`
  (a public video id). Requests are capped (max_records 50-100), spaced with a random
  delay, and logged.

## Outputs
- `output/raw_comments.json` - untouched API pages (audit copy)
- `output/quarantined_comments.csv` - rejected rows with `rejection_reason`
- `logs/ingest_social_comments_YYYYMMDD.log`
- table `stg_social_comments`

## Rules applied
HTML tags, entities, URLs, control and zero-width characters removed; spaces collapsed;
blank author -> ANONYMOUS; dates -> `YYYY-MM-DD` (unreadable -> NULL); duplicates on
`comment_id` keep first; `EMPTY_TEXT` and `TOO_SHORT_SPAM` (< min_word_count words) are
quarantined; rows with no usable `comment_id` go to quarantine as `INVALID_ID` (extra safety
rule). `rating` stays NULL (YouTube has no ratings).
Reconciliation: fetched = loaded + quarantined + duplicates (checked before the load).

## Security
`config/settings.ini`, logs and output files are git-ignored. Never commit the real DB
password or API key.
