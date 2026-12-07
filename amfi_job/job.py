from __future__ import annotations
import argparse
import sys
from typing import Optional
from datetime import datetime, timedelta
import pandas as pd

from .config import Config, convert_date_format
from .amfi_fetch import fetch_nav_text, DataNotAvailableError
from .amfi_parse import parse_nav_text, minimal_nav
from .db import DB
from .merge import merge_nav_with_active, to_daily_movement_docs


def run_once_for_date(date_str: str, verbose: bool = True) -> Optional[dict]:
    """Run the job for a specific date"""
    cfg = Config.from_env().with_date(date_str)

    if verbose:
        print(f"Fetching AMFI NAV file for date: {date_str}")
    
    text = fetch_nav_text(cfg)

    if verbose:
        print("Parsing NAV file...")
    nav_df = parse_nav_text(text)
    nav_df = minimal_nav(nav_df)

    if verbose:
        print("Loading active schemes from MongoDB...")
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
        print(f"Merging {len(nav_df)} nav rows with {len(active)} active schemes...")
    docs = []
    if not nav_df.empty:
        merged_df = merge_nav_with_active(nav_df, active)
        if not merged_df.empty:
            docs = to_daily_movement_docs(merged_df)

    result = None
    if docs:
        if verbose:
            print(f"Upserting {len(docs)} documents into mutualFunds.daily_movement...")
        result = db.bulk_upsert_daily_movement(docs)

    if is_weekday:
        missing_codes = active_codes - {doc["Scheme Code"] for doc in docs}
        if missing_codes:
            missing_codes -= db.get_stored_nav_scheme_codes(date)
        if missing_codes:
            missing_scheme_codes = sorted(map(int, missing_codes))
            db.update_missing_nav_scheme_codes(date_str, missing_scheme_codes)
            print(f"{date_str}: NAVs missing for schemes {missing_scheme_codes}. Will retry this date.")
        else:
            db.clear_pending_nav_date(date_str)

    if verbose:
        print(f"Done processing date: {date_str}")
    return result


def _determine_start_date(latest_date: Optional[datetime], yesterday: datetime, verbose: bool) -> datetime:
    """Determine the start date for processing based on latest DB date"""
    if latest_date is None:
        if verbose:
            print("No existing data found in database. Starting from yesterday.")
        return yesterday
    
    start_date = latest_date.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    if verbose:
        print(f"Latest date in database: {latest_date.strftime('%Y-%m-%d')}")
        print(f"Starting from: {start_date.strftime('%Y-%m-%d')}")
    return start_date


def _process_single_date(date_str: str, verbose: bool) -> Optional[dict]:
    """Process a single date and return the result"""
    try:
        if verbose:
            print(f"\n--- Processing date: {date_str} ---")
        result = run_once_for_date(date_str, verbose)
        if result:
            return {"date": date_str, "result": result}
    except DataNotAvailableError:
        if verbose:
            print(f"No data available for date {date_str}. Skipping to next date.")
    except Exception as e:
        print(f"Error processing date {date_str}: {e}")
    return None


def _process_date_range(start_date: datetime, yesterday: datetime, verbose: bool) -> list:
    """Process all dates from start_date to yesterday"""
    if verbose:
        print(f"Will process dates from {start_date.strftime('%Y-%m-%d')} to {yesterday.strftime('%Y-%m-%d')} (inclusive)")
    
    total_results = []
    current_date = start_date
    
    while current_date <= yesterday:
        date_str = current_date.strftime("%Y-%m-%d")
        result = _process_single_date(date_str, verbose)
        if result:
            total_results.append(result)
        current_date += timedelta(days=1)
    
    if verbose:
        print(f"\n--- Completed processing. Processed {len(total_results)} dates ---")
    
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
        print(
            f"Deleted {deleted_count} daily_movement entries from "
            f"{cleanup_start:%Y-%m-%d} through {latest_day:%Y-%m-%d}."
        )
        latest_date = db.get_latest_date_from_daily_movement()
    
    if verbose:
        print(f"Today: {datetime.now().strftime('%Y-%m-%d')}")
        print(f"Yesterday: {yesterday.strftime('%Y-%m-%d')}")
    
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
            print("Daily movement is already up to date.")
    if start_date <= yesterday:
        total_results.extend(_process_date_range(start_date, yesterday, verbose))
    
    if verbose:
        print("\n--- Generating weekly summary ---")
    db.generate_weekly_summary()
    if verbose:
        print("Weekly summary generated successfully")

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
    try:
        res = run_once(verbose=False, delete_last_2_days=args.delete_last_2_days)
        if res:
            print(res)
    except Exception as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)
