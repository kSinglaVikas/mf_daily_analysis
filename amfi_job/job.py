from __future__ import annotations
import argparse
import logging
import sys
from typing import Optional
from datetime import datetime, timedelta
import pandas as pd

from .config import Config, convert_date_format
from .amfi_fetch import fetch_nav_text, DataNotAvailableError
from .amfi_parse import parse_nav_text, minimal_nav
from .db import DB
from .merge import merge_nav_with_active, to_daily_movement_docs


logger = logging.getLogger(__name__)


def run_once_for_date(date_str: str, verbose: bool = True) -> Optional[dict]:
    """Run the job for a specific date"""
    cfg = Config.from_env().with_date(date_str)

    if verbose:
        logger.info("Fetching AMFI NAV file for date: %s", date_str)
    
    text = fetch_nav_text(cfg)

    if verbose:
        logger.info("Parsing NAV file...")
    nav_df = parse_nav_text(text)
    nav_df = minimal_nav(nav_df)

    if verbose:
        logger.info("Loading active schemes from MongoDB...")
    db = DB(cfg)
    active = db.get_active_schemes()
    if not active:
        return None

    active_codes = set(pd.to_numeric(
        pd.Series([scheme["categoryCode"] for scheme in active]), errors="coerce"
    ).astype("Int64").dropna())
    if not active_codes:
        return None

    date = datetime.strptime(convert_date_format(date_str), "%d-%b-%Y")
    date_str = date.strftime("%Y-%m-%d")
    is_weekday = date.weekday() < 5
    if is_weekday:
        db.mark_nav_date_pending(date_str)
    nav_df = nav_df.loc[
        nav_df["nav_date"].eq(date)
        & nav_df["nav_amt"].notna()
        & ~nav_df["nav_amt"].isin([float("inf"), float("-inf")])
    ]

    if verbose:
        logger.info("Merging %d nav rows with %d active schemes", len(nav_df), len(active))
    docs = []
    if not nav_df.empty:
        merged_df = merge_nav_with_active(nav_df, active)
        if not merged_df.empty:
            docs = to_daily_movement_docs(merged_df)

    result = None
    if docs:
        if verbose:
            logger.info("Upserting %d documents into mutualFunds.daily_movement", len(docs))
        result = db.bulk_upsert_daily_movement(docs)

    if is_weekday:
        missing_codes = active_codes - {doc["Scheme Code"] for doc in docs}
        if missing_codes:
            missing_codes -= db.get_stored_nav_scheme_codes(date)
        if missing_codes:
            missing_scheme_codes = sorted(map(int, missing_codes))
            db.update_missing_nav_scheme_codes(date_str, missing_scheme_codes)
            logger.warning("%s: NAVs missing for schemes %s. Will retry this date.", date_str, missing_scheme_codes)
        else:
            db.clear_pending_nav_date(date_str)

    if verbose:
        logger.info("Done processing date: %s", date_str)
    return result


def _determine_start_date(latest_date: Optional[datetime], yesterday: datetime, verbose: bool) -> datetime:
    """Determine the start date for processing based on latest DB date"""
    if latest_date is None:
        if verbose:
            logger.info("No existing data found in database. Starting from yesterday.")
        return yesterday
    
    start_date = latest_date.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    if verbose:
        logger.info("Latest date in database: %s", latest_date.date())
        logger.info("Starting from: %s", start_date.date())
    return start_date


def _process_single_date(date_str: str, verbose: bool) -> Optional[dict]:
    """Process a single date and return the result"""
    try:
        if verbose:
            logger.info("Processing date: %s", date_str)
        result = run_once_for_date(date_str, verbose)
        if result:
            return {"date": date_str, "result": result}
    except DataNotAvailableError:
        if verbose:
            logger.info("No data available for date %s. Skipping to next date.", date_str)
    except Exception:
        logger.exception("Error processing date %s", date_str)
    return None


def _process_date_range(start_date: datetime, yesterday: datetime, verbose: bool) -> list:
    """Process all dates from start_date to yesterday"""
    if verbose:
        logger.info("Will process dates from %s to %s (inclusive)", start_date.date(), yesterday.date())
    
    total_results = []
    current_date = start_date
    
    while current_date <= yesterday:
        date_str = current_date.strftime("%Y-%m-%d")
        result = _process_single_date(date_str, verbose)
        if result:
            total_results.append(result)
        current_date += timedelta(days=1)
    
    if verbose:
        logger.info("Completed processing. Processed %d dates.", len(total_results))
    
    return total_results


def run_once(verbose: bool = True, delete_last_2_days: bool = False) -> Optional[dict]:
    """Run the job from latest date in DB until yesterday"""
    cfg = Config.from_env()
    db = DB(cfg)
    
    latest_date = db.get_latest_date_from_daily_movement()
    yesterday = datetime.now() - timedelta(days=1)
    cleanup_start = None

    if delete_last_2_days and latest_date is not None:
        latest_day = latest_date.replace(hour=0, minute=0, second=0, microsecond=0)
        cleanup_start = latest_day - timedelta(days=1)
        cleanup_end = latest_day + timedelta(days=1)
        deleted_count = db.delete_daily_movement_range(cleanup_start, cleanup_end)
        logger.info(
            "Deleted %d daily_movement entries from %s through %s.",
            deleted_count,
            cleanup_start.date(),
            latest_day.date(),
        )
        latest_date = db.get_latest_date_from_daily_movement()
    
    if verbose:
        logger.info("Today: %s", datetime.now().date())
        logger.info("Yesterday: %s", yesterday.date())
    
    start_date = _determine_start_date(latest_date, yesterday, verbose)
    if cleanup_start is not None:
        start_date = min(start_date, cleanup_start)
    
    retry_dates = [
        date_str for date_str in db.get_pending_nav_dates(yesterday.strftime("%Y-%m-%d"))
        if date_str < start_date.strftime("%Y-%m-%d")
        and datetime.fromisoformat(date_str).weekday() < 5
    ]
    total_results = []
    for date_str in retry_dates:
        result = _process_single_date(date_str, verbose)
        if result:
            total_results.append(result)

    if start_date > yesterday and not retry_dates:
        if verbose:
            logger.info("Daily movement is already up to date.")
    if start_date <= yesterday:
        total_results.extend(_process_date_range(start_date, yesterday, verbose))
    
    if verbose:
        logger.info("Generating weekly summary")
    db.generate_weekly_summary()
    if verbose:
        logger.info("Weekly summary generated successfully")

    if start_date > yesterday and not retry_dates:
        return {"message": "Database is up to date"}
    
    return {
        "processed_dates": len(total_results),
        "results": total_results
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Fetch AMFI NAV data and update summaries.")
    parser.add_argument(
        "--delete-last-2-days",
        action="store_true",
        help="Delete the latest stored day and preceding calendar day before reprocessing.",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    try:
        res = run_once(verbose=False, delete_last_2_days=args.delete_last_2_days)
        if res:
            sys.stdout.write(f"{res}\n")
    except Exception:
        logger.exception("AMFI daily job failed")
        sys.exit(1)
