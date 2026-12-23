##############################################################################
# Script Name   : validate_clean_transform.py
# Objective     : Validate, cleanse and transform pharmacy orders.
# Created By    : Sadia
# Created Date  : 23-12-2026
# Modified By   :
# Modified Date :
# Comments      : Batch 16 - Python Task 7
##############################################################################

# Step 1: Load configuration and initialize a persistent shared log.
# Step 2: Create the PostgreSQL engine and establish a connection.
# Step 3: Initialize the destination table from the SQL file.
# Step 4: Validate incoming CSV file sizes and required headers.
# Step 5: Cleanse, deduplicate, quarantine and transform valid records.
# Step 6: Load in a transaction, archive processed files and reconcile totals.

import configparser
import logging
import shutil
import sys
from datetime import datetime
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError


# 1. Configuration and Logging
ROOT = Path(__file__).resolve().parents[1]
SETTINGS_FILE = ROOT / "config" / "settings.ini"
TIMESTAMP_FILE = ROOT / "logs" / ".validate_clean_transform_timestamp"


def load_settings():
    config = configparser.ConfigParser()
    if not config.read(SETTINGS_FILE):
        raise RuntimeError(f"Configuration file not found: {SETTINGS_FILE}")
    return config


def initialize_logging(logs_dir):
    logs_dir.mkdir(parents=True, exist_ok=True)
    if TIMESTAMP_FILE.exists():
        timestamp = TIMESTAMP_FILE.read_text(encoding="utf-8").strip()
    else:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        TIMESTAMP_FILE.write_text(timestamp, encoding="utf-8")

    log_path = logs_dir / f"validate_clean_transform_{timestamp}.log"
    logger = logging.getLogger("validate_clean_transform")
    logger.handlers.clear()
    logger.setLevel(logging.INFO)
    logger.propagate = False
    formatter = logging.Formatter("%(message)s")

    terminal_handler = logging.StreamHandler(sys.stdout)
    terminal_handler.setFormatter(formatter)
    file_handler = logging.FileHandler(log_path, mode="a", encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(terminal_handler)
    logger.addHandler(file_handler)
    return logger, log_path


# 2. Database Connection
def create_database_engine(config):
    database = config["database"]
    password = quote_plus(database["password"])
    url = (
        f"postgresql+psycopg2://{database['user']}:{password}@"
        f"{database['host']}:{database['port']}/{database['dbname']}"
    )
    return create_engine(url)


# 3. Schema Initialization
def initialize_table(engine, sql_file):
    sql = sql_file.read_text(encoding="utf-8")
    with engine.begin() as connection:
        connection.execute(text(sql))


# 4. File-Level Validation
def validate_incoming_files(incoming_dir, rejected_dir, min_size, required_columns, logger):
    valid_files = []
    rejected_count = 0
    rejected_dir.mkdir(parents=True, exist_ok=True)

    for file_path in sorted(incoming_dir.glob("*.csv")):
        size = file_path.stat().st_size
        if size < min_size:
            logger.info(
                f"step_4: error: {file_path.name} rejected; undersized payload "
                f"{size} bytes < {min_size} bytes minimum."
            )
            shutil.move(str(file_path), str(rejected_dir / file_path.name))
            rejected_count += 1
            continue

        try:
            headers = set(pd.read_csv(file_path, nrows=0).columns)
        except Exception as exc:
            logger.info(f"step_4: error: {file_path.name} rejected; unreadable header: {exc}")
            shutil.move(str(file_path), str(rejected_dir / file_path.name))
            rejected_count += 1
            continue

        missing = [column for column in required_columns if column not in headers]
        if missing:
            logger.info(
                f"step_4: error: {file_path.name} rejected; missing required columns: "
                f"{', '.join(missing)}."
            )
            shutil.move(str(file_path), str(rejected_dir / file_path.name))
            rejected_count += 1
            continue

        valid_files.append(file_path)

    return valid_files, rejected_count


# 5. Data Cleansing, Quarantine and Transformation
def parse_mixed_dates(series):
    values = series.astype("string").str.strip()
    iso_dates = pd.to_datetime(
        values.where(values.str.match(r"^\d{4}-\d{2}-\d{2}$")),
        format="%Y-%m-%d",
        errors="coerce",
    )
    slash_dates = pd.to_datetime(
        values.where(values.str.match(r"^\d{2}/\d{2}/\d{4}$")),
        format="%d/%m/%Y",
        errors="coerce",
    )
    return iso_dates.fillna(slash_dates).dt.date


def cleanse_valid_files(valid_files, max_rebate, logger):
    frames = []
    quarantine_frames = []
    duplicate_count = 0
    source_count = 0
    cancelled_count = 0

    text_columns = ["order_id", "drug_code", "hcp_name", "territory", "order_status"]
    for file_path in valid_files:
        frame = pd.read_csv(file_path)
        source_count += len(frame)
        frame[text_columns] = frame[text_columns].apply(
            lambda column: column.astype("string").str.strip().str.upper()
        )
        frame["rebate_pct"] = pd.to_numeric(frame["rebate_pct"], errors="coerce").fillna(0.00)
        frame["vials_qty"] = pd.to_numeric(frame["vials_qty"], errors="coerce")
        frame["unit_price_usd"] = pd.to_numeric(frame["unit_price_usd"], errors="coerce")
        frame["order_date"] = parse_mixed_dates(frame["order_date"])

        before_deduplication = len(frame)
        frame = frame.drop_duplicates(subset=["order_id"], keep="last")
        duplicate_count += before_deduplication - len(frame)

        invalid_qty = frame["vials_qty"].isna() | (frame["vials_qty"] <= 0)
        invalid_rebate = frame["rebate_pct"].isna() | (
            (frame["rebate_pct"] < 0) | (frame["rebate_pct"] > max_rebate)
        )
        quarantine_frame = frame.loc[invalid_qty | invalid_rebate].copy()
        quarantine_frame["rejection_reason"] = [
            "INVALID_QTY" if invalid_qty.loc[index] else "REBATE_OUT_OF_RANGE"
            for index in quarantine_frame.index
        ]
        quarantine_frames.append(quarantine_frame)

        quarantine_mask = invalid_qty | invalid_rebate
        remaining = frame.loc[~quarantine_mask].copy()
        cancelled = remaining["order_status"].eq("CANCELLED")
        cancelled_count += int(cancelled.sum())
        remaining = remaining.loc[~cancelled].copy()

        remaining["vials_qty"] = remaining["vials_qty"].astype("int64")
        remaining["unit_price_usd"] = remaining["unit_price_usd"].astype("float64")
        remaining["rebate_pct"] = remaining["rebate_pct"].astype("float64")
        remaining["gross_amount_usd"] = (
            remaining["vials_qty"] * remaining["unit_price_usd"]
        ).round(2)
        remaining["net_amount_usd"] = (
            remaining["gross_amount_usd"]
            * (1 - (remaining["rebate_pct"] / 100))
        ).round(2)
        frames.append(remaining)

    clean = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    quarantine = (
        pd.concat(quarantine_frames, ignore_index=True)
        if quarantine_frames
        else pd.DataFrame()
    )
    quarantine_count = len(quarantine)
    logger.info(
        f"step_5: Rows read: {source_count}; duplicates removed: {duplicate_count}; "
        f"quarantined: {quarantine_count}; transformed: {len(clean)}."
    )
    return clean, quarantine, source_count, duplicate_count, quarantine_count, cancelled_count


# 6. Database Loading, Archival and Reconciliation
def write_quarantine(quarantine_csv, quarantine):
    quarantine_csv.parent.mkdir(parents=True, exist_ok=True)
    if quarantine.empty:
        quarantine_csv.write_text("", encoding="utf-8")
        return

    columns = [
        "order_id", "drug_code", "hcp_name", "territory", "vials_qty",
        "unit_price_usd", "rebate_pct", "order_date", "order_status",
        "rejection_reason",
    ]
    available = [column for column in columns if column in quarantine.columns]
    quarantine.loc[:, available].to_csv(quarantine_csv, index=False)


def load_and_archive(engine, clean, valid_files, archive_dir, logger):
    archive_dir.mkdir(parents=True, exist_ok=True)
    with engine.begin() as connection:
        connection.execute(text("TRUNCATE TABLE stg_clean_pharmacy_orders"))
        if not clean.empty:
            clean.to_sql(
                "stg_clean_pharmacy_orders",
                con=connection,
                if_exists="append",
                index=False,
            )

    archived = []
    for file_path in valid_files:
        destination = archive_dir / file_path.name
        if destination.exists():
            destination = archive_dir / f"{file_path.stem}_{datetime.now().strftime('%Y%m%d_%H%M%S')}{file_path.suffix}"
        shutil.move(str(file_path), str(destination))
        archived.append(destination.name)
    return len(clean), archived


def main():
    config = load_settings()
    logs_dir = ROOT / config["paths"]["logs_dir"]
    logger, log_path = initialize_logging(logs_dir)
    logger.info(f"validate_clean_transform.py started at {datetime.now().strftime('%d/%m/%Y %H:%M:%S')}")

    incoming_dir = ROOT / config["paths"]["incoming_dir"]
    archive_dir = ROOT / config["paths"]["archive_dir"]
    rejected_dir = ROOT / config["paths"]["rejected_dir"]
    quarantine_csv = ROOT / config["paths"]["quarantine_csv"]
    sql_file = ROOT / config["paths"]["sql_init_file"]
    min_size = config.getint("validation", "min_file_size_bytes")
    required_columns = [
        column.strip()
        for column in config["validation"]["required_columns"].split(",")
        if column.strip()
    ]
    max_rebate = config.getfloat("validation", "max_rebate_pct")
    incoming_dir.mkdir(parents=True, exist_ok=True)

    try:
        engine = create_database_engine(config)
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
        logger.info("step_1: Configuration loaded and logging initialized.")
        logger.info("step_2: PostgreSQL connection established.")

        initialize_table(engine, sql_file)
        logger.info("step_3: Destination table initialized.")

        valid_files, rejected_count = validate_incoming_files(
            incoming_dir, rejected_dir, min_size, required_columns, logger
        )
        logger.info(
            f"step_4: File validation and rejection counts: "
            f"{len(valid_files)} accepted; {rejected_count} rejected."
        )

        clean, quarantine, source_count, duplicate_count, quarantine_count, cancelled_count = (
            cleanse_valid_files(valid_files, max_rebate, logger)
        )
        write_quarantine(quarantine_csv, quarantine)

        loaded_count, archived = load_and_archive(
            engine, clean, valid_files, archive_dir, logger
        )
        balanced = source_count == (
            loaded_count + quarantine_count + duplicate_count + cancelled_count
        )
        logger.info(
            f"step_6: Rows loaded: {loaded_count}; archived files: "
            f"{', '.join(archived) if archived else 'none'}; reconciliation: "
            f"{source_count} = {loaded_count} + {quarantine_count} + "
            f"{duplicate_count} + {cancelled_count} "
            f"{'(balanced)' if balanced else '(not balanced)' }."
        )
    except (SQLAlchemyError, OSError, RuntimeError, ValueError) as exc:
        logger.info(f"step_6: error: {exc}")
    finally:
        logger.info(f"validate_clean_transform.py completed at {datetime.now().strftime('%d/%m/%Y %H:%M:%S')}")


if __name__ == "__main__":
    main()
