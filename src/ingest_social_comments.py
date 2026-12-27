#!/usr/bin/env python3
# ==============================================================================
# Script Name  : ingest_social_comments.py
# Objective    : Pull 50-100 public YouTube comments through the official API,
#                save the raw payload, clean and validate the text, quarantine
#                unusable rows, add text features and load the clean rows into
#                PostgreSQL (stg_social_comments) with a reconciliation audit.
# Created By   : Nikhilesh
# Created Date : 27-12-26
# Modified Date: NIL
# Modified By  : NIL
# Comments :
#        [database]      - host, port, dbname, user, password
#        [paths]         - raw_json_file, quarantine_csv, sql_init_file, log_file
#        [extraction]    - source_platform, target_id, max_records, min_delay_sec, max_delay_sec, youtube_api_key
#        [extraction+]   - page_size, offline_sample_file (both optional)
#        [preprocessing] - min_word_count, flag_keywords
# ==============================================================================
#
# PSEUDOCODE (main steps only)
#   1. Read settings.ini, create folders, start logging
#   2. Connect to PostgreSQL and create the staging table
#   3. Extract comments page by page (API or saved sample) and save raw JSON
#   4. Clean text/author/date, drop duplicates, quarantine bad rows
#   5. Add char_count, word_count and keyword_flag
#   6. Truncate + load in one transaction, then reconcile the counts
# ==============================================================================

import configparser
import html
import json
import logging
import random
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from googleapiclient.discovery import build
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# ------------------------------------------------------------------------------
# Constants (fixed values used by several functions)
# ------------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[1]      # folder that holds src/, config/, sql/ ...
CONFIG_FILE = PROJECT_ROOT / "config" / "settings.ini"  # settings file (never committed to Git)
SCRIPT_NAME = Path(__file__).stem                       # "ingest_social_comments"
TABLE_NAME = "stg_social_comments"                      # staging table we load
MAX_API_REQUESTS = 20                                   # safety cap on network calls per run
HTML_TAG_RE = re.compile(r"</?[a-zA-Z][^>]*>")          # a real tag such as <b> or <a href=..>
URL_RE = re.compile(r"https?://\S+|www\.\S+")           # links to remove
CONTROL_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f\u200b-\u200d\u2060\ufeff]")  # hidden chars
SPACE_RE = re.compile(r"\s+")                           # any run of whitespace
DATE_FORMATS = ["%d %B %Y", "%d %b %Y", "%B %d, %Y", "%b %d, %Y", "%d/%m/%Y"]  # non-ISO dates
logger = logging.getLogger(SCRIPT_NAME)


# ==============================================================================
# PART A - STEP 1: CONFIGURATION, FOLDERS AND LOGGING
# ==============================================================================

# ------------------------------------------------------------------------------
# PART A - STEP 1a: Load settings.ini
# ------------------------------------------------------------------------------
def load_config(config_path: Path = CONFIG_FILE) -> configparser.ConfigParser:
    """Read settings.ini and return the parser; fail clearly if the file is missing."""
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")
    config = configparser.ConfigParser()
    config.read(config_path, encoding="utf-8")
    return config


# ------------------------------------------------------------------------------
# PART A - STEP 1b: Read and validate every setting
# ------------------------------------------------------------------------------
def read_settings(config: configparser.ConfigParser) -> dict:
    """Collect all settings into one dict and validate the ones that can break the run."""
    ext = config["extraction"] if config.has_section("extraction") else {}
    pre = config["preprocessing"] if config.has_section("preprocessing") else {}
    paths = config["paths"]

    settings = {
        "db": dict(config["database"]),
        "raw_json_file": PROJECT_ROOT / paths.get("raw_json_file", "output/raw_comments.json"),
        "quarantine_csv": PROJECT_ROOT / paths.get("quarantine_csv", "output/quarantined_comments.csv"),
        "sql_init_file": PROJECT_ROOT / paths.get("sql_init_file", "sql/create_social_comments_table.sql"),
        "log_dir": PROJECT_ROOT / paths.get("log_file", "logs"),
        "source_platform": ext.get("source_platform", "YOUTUBE_API").strip().upper(),
        "target_id": ext.get("target_id", "").strip(),
        "api_key": ext.get("youtube_api_key", "").strip(),
        "offline_file": ext.get("offline_sample_file", "").strip(),
        "min_word_count": int(pre.get("min_word_count", 3)),
        "keywords": [k.strip() for k in pre.get("flag_keywords", "").split(",") if k.strip()],
    }
    settings["max_records"] = int(ext.get("max_records", 75))
    settings["min_delay"] = float(ext.get("min_delay_sec", 2))
    settings["max_delay"] = float(ext.get("max_delay_sec", 5))
    settings["page_size"] = int(ext.get("page_size", 25) or 25)

    # Validation: stop early with a clear message instead of failing half-way.
    if settings["source_platform"] != "YOUTUBE_API":
        raise ValueError(f"source_platform '{settings['source_platform']}' is not supported; use YOUTUBE_API")
    if not 50 <= settings["max_records"] <= 100:
        raise ValueError(f"max_records must be between 50 and 100 (got {settings['max_records']})")
    if not 0 <= settings["min_delay"] <= settings["max_delay"]:
        raise ValueError("min_delay_sec must be >= 0 and <= max_delay_sec")
    if not 1 <= settings["page_size"] <= 100:
        raise ValueError("page_size must be between 1 and 100")
    if settings["min_word_count"] < 1:
        raise ValueError("min_word_count must be at least 1")
    if not settings["target_id"] or len(settings["target_id"]) > 50:
        raise ValueError("target_id must be set and at most 50 characters")
    if len(settings["source_platform"]) > 20:
        raise ValueError("source_platform is longer than 20 characters")
    if not settings["offline_file"]:
        if "REPLACE_WITH" in settings["api_key"] or not settings["api_key"]:
            raise ValueError("youtube_api_key is not set (or set offline_sample_file to use saved data)")
        if "REPLACE_WITH" in settings["target_id"]:
            raise ValueError("target_id still has the placeholder value; put a public video id")
    else:
        settings["offline_file"] = PROJECT_ROOT / settings["offline_file"]
    return settings


# ------------------------------------------------------------------------------
# PART A - STEP 1c: Create output folders
# ------------------------------------------------------------------------------
def create_directories(settings: dict) -> None:
    """Make sure the log, raw JSON and quarantine folders exist."""
    settings["log_dir"].mkdir(parents=True, exist_ok=True)
    settings["raw_json_file"].parent.mkdir(parents=True, exist_ok=True)
    settings["quarantine_csv"].parent.mkdir(parents=True, exist_ok=True)


# ------------------------------------------------------------------------------
# PART A - STEP 1d: Build today's log file path
# ------------------------------------------------------------------------------
def build_log_path(settings: dict) -> Path:
    """Log file name = script name + date, e.g. ingest_social_comments_20261227.log."""
    return settings["log_dir"] / f"{SCRIPT_NAME}_{datetime.now():%Y%m%d}.log"


# ------------------------------------------------------------------------------
# PART A - STEP 1e: Start logging (console + file, no print)
# ------------------------------------------------------------------------------
def setup_logging(log_path: Path) -> None:
    """Send every message to the screen and to the log file."""
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    for handler in (logging.StreamHandler(sys.stdout), logging.FileHandler(log_path, encoding="utf-8")):
        handler.setFormatter(fmt)
        logger.addHandler(handler)


# ==============================================================================
# PART A - STEP 2: DATABASE CONNECTION AND TABLE CREATION
# ==============================================================================

# ------------------------------------------------------------------------------
# PART A - STEP 2a: Create the engine and test the login
# ------------------------------------------------------------------------------
def create_db_engine(db: dict):
    """Build the SQLAlchemy engine and open one connection to prove the login works."""
    url = URL.create(
        "postgresql+psycopg2",
        username=db["user"], password=db["password"],
        host=db["host"], port=int(db["port"]), database=db["dbname"],
    )
    engine = create_engine(url)
    with engine.connect():          # engine is lazy; this really tests the connection
        pass
    return engine


# ------------------------------------------------------------------------------
# PART A - STEP 2b: Create stg_social_comments if it is missing
# ------------------------------------------------------------------------------
def init_schema(engine, sql_file: Path) -> None:
    """Run the CREATE TABLE IF NOT EXISTS script inside one transaction."""
    if not sql_file.exists():
        raise FileNotFoundError(f"SQL file not found: {sql_file}")
    with engine.begin() as conn:
        conn.exec_driver_sql(sql_file.read_text(encoding="utf-8"))


# ==============================================================================
# PART B - STEP 3: EXTRACTION (YouTube API pages -> flat rows -> raw JSON)
# ==============================================================================

# ------------------------------------------------------------------------------
# PART B - STEP 3a: Fetch pages from the live YouTube Data API v3
# ------------------------------------------------------------------------------
def fetch_pages_api(settings: dict) -> list:
    """Call commentThreads().list page by page with a random pause between calls."""
    youtube = build("youtube", "v3", developerKey=settings["api_key"], cache_discovery=False)
    pages, fetched, token = [], 0, None
    while fetched < settings["max_records"] and len(pages) < MAX_API_REQUESTS:
        wanted = min(settings["page_size"], settings["max_records"] - fetched)
        params = {"part": "snippet", "videoId": settings["target_id"],
                  "maxResults": wanted, "textFormat": "html"}
        if token:
            params["pageToken"] = token          # only sent from the 2nd request onwards
        try:
            response = youtube.commentThreads().list(**params).execute()
        except Exception as exc:                  # network, quota, bad key, comments disabled ...
            if not pages:
                raise RuntimeError(f"YouTube API request failed: {exc}") from exc
            logger.warning("API request %d failed (%s). Continuing with %d records already fetched.",
                           len(pages) + 1, exc, fetched)
            break
        pages.append(response)
        fetched += len(response.get("items", []))
        logger.info("API request %d done: %d items (running total %d)",
                    len(pages), len(response.get("items", [])), fetched)
        token = response.get("nextPageToken")
        if not token or fetched >= settings["max_records"]:
            break
        pause = random.uniform(settings["min_delay"], settings["max_delay"])
        logger.info("Waiting %.2f sec before the next request (polite jitter delay)", pause)
        time.sleep(pause)
    return pages


# ------------------------------------------------------------------------------
# PART B - STEP 3b: Read saved API responses (offline sample mode)
# ------------------------------------------------------------------------------
def fetch_pages_offline(settings: dict) -> list:
    """Load a JSON list of saved API response pages instead of calling YouTube."""
    sample = settings["offline_file"]
    if not sample.exists():
        raise FileNotFoundError(f"offline_sample_file not found: {sample}")
    pages = json.loads(sample.read_text(encoding="utf-8"))
    if not isinstance(pages, list) or not all(isinstance(p, dict) for p in pages):
        raise ValueError("offline sample must be a JSON list of API response objects")
    logger.info("Offline mode: reading saved API responses from %s (no network call, no delay)", sample.name)
    return pages


# ------------------------------------------------------------------------------
# PART B - STEP 3c: Flatten API pages into simple rows (stop at max_records)
# ------------------------------------------------------------------------------
def flatten_pages(pages: list, settings: dict) -> list:
    """Turn nested API items into flat dicts; missing fields become empty strings."""
    rows = []
    for page in pages:
        for item in page.get("items", []):
            top = (item.get("snippet") or {}).get("topLevelComment") or {}
            sn = top.get("snippet") or {}
            rows.append({
                "comment_id": str(item.get("id") or top.get("id") or "").strip(),
                "author_raw": sn.get("authorDisplayName") or "",
                "raw_text": sn.get("textDisplay") or sn.get("textOriginal") or "",
                "date_raw": sn.get("publishedAt") or "",
            })
            if len(rows) >= settings["max_records"]:
                return rows
    return rows


# ------------------------------------------------------------------------------
# PART B - STEP 3d: Save the untouched API payload
# ------------------------------------------------------------------------------
def save_raw_snapshot(pages: list, path: Path) -> None:
    """Write the raw API pages to output/raw_comments.json (audit copy)."""
    path.write_text(json.dumps(pages, ensure_ascii=False, indent=2), encoding="utf-8")


# ------------------------------------------------------------------------------
# PART B - STEP 3e: Run the whole extraction step
# ------------------------------------------------------------------------------
def extract_comments(settings: dict):
    """Fetch pages (API or offline), save the raw snapshot and return (rows, request_count)."""
    logger.info("Extraction started. Target: %s | Target ID: %s | Max Cap: %d",
                settings["source_platform"], settings["target_id"], settings["max_records"])
    pages = fetch_pages_offline(settings) if settings["offline_file"] else fetch_pages_api(settings)
    rows = flatten_pages(pages, settings)
    # Pages that were not needed because of the cap are not counted as requests.
    used, total = 0, 0
    for page in pages:
        if total >= len(rows):
            break
        used += 1
        total += len(page.get("items", []))
    logger.info("Extraction complete. Fetched %d raw payload records across %d network requests.",
                len(rows), used)
    save_raw_snapshot(pages, settings["raw_json_file"])
    logger.info("Raw snapshot saved to %s", settings["raw_json_file"].relative_to(PROJECT_ROOT).as_posix())
    return rows, used


# ==============================================================================
# PART C - STEP 4: CLEANSING, DEDUPLICATION AND QUARANTINE
# ==============================================================================

# ------------------------------------------------------------------------------
# PART C - STEP 4a: Clean one comment text
# ------------------------------------------------------------------------------
def clean_text(raw) -> str:
    """Strip HTML tags, decode entities, remove links and hidden characters, tidy spaces."""
    value = "" if raw is None else str(raw)
    value = HTML_TAG_RE.sub(" ", value)          # real tags first, so "&lt;b&gt;" stays as text
    value = html.unescape(value)                 # &amp; -> &  , &eacute; -> e-acute
    value = HTML_TAG_RE.sub(" ", value)          # tags that were hidden behind entities
    value = URL_RE.sub(" ", value)               # remove http(s):// and www. links
    value = CONTROL_RE.sub("", value)            # control and zero-width characters
    return SPACE_RE.sub(" ", value).strip()      # tabs/newlines/double spaces -> one space


# ------------------------------------------------------------------------------
# PART C - STEP 4b: Scrub one author name
# ------------------------------------------------------------------------------
def clean_author(raw) -> str:
    """Remove tags/odd characters; blank names become ANONYMOUS; keep within 150 chars."""
    name = clean_text(raw)
    return (name or "ANONYMOUS")[:150]


# ------------------------------------------------------------------------------
# PART C - STEP 4c: Convert any date text to a real date (or None)
# ------------------------------------------------------------------------------
def parse_comment_date(raw):
    """Handle ISO timestamps and formats like '14 October 2023'; unreadable -> None."""
    value = ("" if raw is None else str(raw)).strip()
    if not value:
        return None
    try:                                          # ISO: 2023-10-14T09:15:30Z or 2023-10-14
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(timezone.utc)
        return parsed.date()
    except ValueError:
        pass
    for fmt in DATE_FORMATS:                      # written-out dates
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            continue
    return None


# ------------------------------------------------------------------------------
# PART C - STEP 4d: Build the cleaned DataFrame from the flat rows
# ------------------------------------------------------------------------------
def build_clean_frame(rows: list, settings: dict) -> pd.DataFrame:
    """Apply text, author and date cleaning to every row and add platform columns."""
    df = pd.DataFrame(rows, columns=["comment_id", "author_raw", "raw_text", "date_raw"])
    df["source_platform"] = settings["source_platform"]
    df["source_target_id"] = settings["target_id"]
    df["author_name"] = df["author_raw"].map(clean_author)
    df["cleaned_text"] = df["raw_text"].map(clean_text)
    df["comment_date"] = df["date_raw"].map(parse_comment_date)
    df["rating"] = None                           # YouTube has no star rating: keep NULL
    return df


# ------------------------------------------------------------------------------
# PART C - STEP 4e: Split rows into keep / duplicates / quarantine
# ------------------------------------------------------------------------------
def split_quality(df: pd.DataFrame, min_words: int):
    """Return (clean_df, quarantine_df, duplicate_count) using the handout's rules."""
    # Extension: a row with no usable id cannot be a primary key, so it is quarantined.
    bad_id = (df["comment_id"] == "") | (df["comment_id"].str.len() > 100)
    quarantine_id = df[bad_id].assign(rejection_reason="INVALID_ID")
    candidates = df[~bad_id]

    dup_mask = candidates.duplicated(subset="comment_id", keep="first")   # first copy wins
    duplicate_count = int(dup_mask.sum())
    candidates = candidates[~dup_mask]

    words = candidates["cleaned_text"].str.split().str.len()
    empty = candidates["cleaned_text"] == ""
    short = ~empty & (words < min_words)
    quarantine_text = pd.concat([
        candidates[empty].assign(rejection_reason="EMPTY_TEXT"),
        candidates[short].assign(rejection_reason="TOO_SHORT_SPAM"),
    ])
    keep = candidates[~empty & ~short].copy()
    quarantine = pd.concat([quarantine_id, quarantine_text]).sort_index()
    return keep, quarantine, duplicate_count


# ------------------------------------------------------------------------------
# PART C - STEP 4f: Write the quarantine CSV
# ------------------------------------------------------------------------------
def export_quarantine(quarantine: pd.DataFrame, path: Path) -> None:
    """Save rejected rows (header only when there are none) with the original raw text."""
    out = quarantine[["comment_id", "source_platform", "author_name", "raw_text", "rejection_reason"]]
    out.to_csv(path, index=False, encoding="utf-8")


# ==============================================================================
# PART D - STEP 5: FEATURE ENGINEERING
# ==============================================================================

# ------------------------------------------------------------------------------
# PART D - STEP 5a: Add char_count, word_count and keyword_flag
# ------------------------------------------------------------------------------
def add_features(df: pd.DataFrame, keywords: list) -> pd.DataFrame:
    """Add text-length metrics and a TRUE/FALSE flag for the business keywords."""
    df = df.copy()
    df["char_count"] = df["cleaned_text"].str.len().astype(int)
    df["word_count"] = df["cleaned_text"].str.split().str.len().astype(int)
    if keywords:
        pattern = "|".join(re.escape(k) for k in keywords)
        df["keyword_flag"] = df["cleaned_text"].str.contains(pattern, case=False, regex=True)
    else:
        df["keyword_flag"] = False
    df["keyword_flag"] = df["keyword_flag"].astype(bool)
    return df


# ==============================================================================
# PART D - STEP 6: LOAD AND RECONCILE
# ==============================================================================

# ------------------------------------------------------------------------------
# PART D - STEP 6a: Reconcile the counts (run BEFORE loading)
# ------------------------------------------------------------------------------
def reconcile(fetched: int, loaded: int, quarantined: int, duplicates: int) -> bool:
    """fetched must equal loaded + quarantined + duplicates; nothing may disappear."""
    return fetched == loaded + quarantined + duplicates


# ------------------------------------------------------------------------------
# PART D - STEP 6b: Truncate and insert in one transaction
# ------------------------------------------------------------------------------
def load_comments(engine, df: pd.DataFrame) -> int:
    """Replace the table contents atomically so a re-run never doubles the data."""
    cols = ["comment_id", "source_platform", "source_target_id", "author_name", "rating",
            "comment_date", "cleaned_text", "char_count", "word_count", "keyword_flag"]
    out = df[cols].astype(object).where(df[cols].notna(), None)   # NaN / NaT -> NULL
    with engine.begin() as conn:                                  # rolls back on any error
        conn.execute(text(f"TRUNCATE TABLE {TABLE_NAME}"))
        out.to_sql(TABLE_NAME, con=conn, if_exists="append", index=False)
    return len(out)


# ==============================================================================
# PART D - STEP 6c: PIPELINE ORCHESTRATION
# ==============================================================================
def run_pipeline() -> None:
    """Run steps 1-6 in order; any exception is handled by main()."""
    config = load_config()
    settings = read_settings(config)
    create_directories(settings)
    setup_logging(build_log_path(settings))

    logger.info("Initialized ingestion pipeline. Configuration loaded from config/settings.ini")
    logger.info("step_1: setup started")
    engine = create_db_engine(settings["db"])
    init_schema(engine, settings["sql_init_file"])
    logger.info("Database connection established. Initialized schema via %s",
                settings["sql_init_file"].relative_to(PROJECT_ROOT).as_posix())
    logger.info("step_1: setup completed successfully")

    logger.info("step_2: extraction started")
    rows, _requests = extract_comments(settings)
    fetched = len(rows)
    if fetched == 0:
        raise RuntimeError("No comments were fetched; check target_id or the sample file")
    logger.info("step_2: extraction completed successfully")

    logger.info("step_3: cleansing and quality checks started")
    df = build_clean_frame(rows, settings)
    clean, quarantine, duplicates = split_quality(df, settings["min_word_count"])
    export_quarantine(quarantine, settings["quarantine_csv"])
    logger.info("Data quality check complete: %d duplicates dropped, %d records routed to quarantine.",
                duplicates, len(quarantine))
    logger.info("step_3: cleansing and quality checks completed successfully")

    logger.info("step_4: feature engineering started")
    clean = add_features(clean, settings["keywords"])
    logger.info("step_4: feature engineering completed successfully")

    loaded, quarantined = len(clean), len(quarantine)
    balanced = reconcile(fetched, loaded, quarantined, duplicates)
    audit = "Audit Reconciliation: Fetched (%d) == Loaded (%d) + Quarantined (%d) + Duplicates (%d). Status: %s"
    if not balanced:
        logger.error(audit, fetched, loaded, quarantined, duplicates, "UNBALANCED")
        raise RuntimeError("Reconciliation failed; nothing was loaded")

    logger.info("step_5: load started")
    load_comments(engine, clean)
    logger.info("Successfully loaded %d cleansed records into %s.", loaded, TABLE_NAME)
    logger.info("step_5: load completed successfully")
    logger.info(audit, fetched, loaded, quarantined, duplicates, "BALANCED")


# ------------------------------------------------------------------------------
# PART D - STEP 6d: Entry point (exit code 0 = success, 1 = failure)
# ------------------------------------------------------------------------------
def main() -> int:
    """Run the pipeline and turn any error into a logged message and exit code 1."""
    try:
        run_pipeline()
        return 0
    except Exception as exc:
        reason = (str(exc).strip().splitlines() or [type(exc).__name__])[0]   # first line only
        if logger.handlers:
            logger.error("Pipeline failed: %s", reason)
        else:                                     # failed before logging was ready
            logging.basicConfig(level=logging.ERROR, format="%(asctime)s | %(levelname)s | %(message)s")
            logging.error("Pipeline failed: %s", reason)
        return 1


if __name__ == "__main__":
    sys.exit(main())
