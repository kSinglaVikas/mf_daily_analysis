from __future__ import annotations
from typing import Iterable, List, Dict, Any, Optional
from pymongo import MongoClient, UpdateOne
from datetime import datetime

from .config import Config


class DB:
    def __init__(self, cfg: Config):
        self.client = MongoClient(cfg.mongodb_uri)
        self.db_reporting = self.client[cfg.db_reporting]
        self.db_mutual = self.client[cfg.db_mutualfunds]

    def get_active_schemes(self) -> List[Dict[str, Any]]:
        coll = self.db_reporting["mf_activeSchemes"]
        # Expect fields: scheme_code, amc_code, category, sub_category, etc.
        docs = list(coll.find({}, {"_id": 0}))
        return docs
    
    def get_latest_date_from_daily_movement(self) -> Optional[datetime]:
        """Get the latest date from the daily_movement collection"""
        coll = self.db_mutual["daily_movement"]
        # Find the document with the maximum Date field
        result = coll.find_one(
            {"Date": {"$ne": None}},  # Exclude null dates
            sort=[("Date", -1)]  # Sort by Date descending
        )
        if result and result.get("Date"):
            return result["Date"]
        return None

    def delete_daily_movement_range(self, start_date: datetime, end_date: datetime) -> int:
        """Delete daily entries in a half-open date range."""
        result = self.db_mutual["daily_movement"].delete_many(
            {"Date": {"$gte": start_date, "$lt": end_date}}
        )
        return result.deleted_count

    def get_pending_nav_dates(self, through_date: str) -> list[str]:
        collection = self.db_mutual["pending_nav_dates"]
        return [doc["_id"] for doc in collection.find({"_id": {"$lte": through_date}}).sort("_id", 1)]

    def mark_nav_date_pending(self, date_str: str) -> None:
        self.db_mutual["pending_nav_dates"].update_one(
            {"_id": date_str}, {"$set": {"nav_date": datetime.fromisoformat(date_str)}}, upsert=True
        )

    def clear_pending_nav_date(self, date_str: str) -> None:
        self.db_mutual["pending_nav_dates"].delete_one({"_id": date_str})

    def update_missing_nav_scheme_codes(self, date_str: str, scheme_codes: list[int]) -> None:
        self.db_mutual["pending_nav_dates"].update_one(
            {"_id": date_str}, {"$set": {"missing_scheme_codes": scheme_codes}}
        )

    def get_stored_nav_scheme_codes(self, date: datetime) -> set[int]:
        codes = self.db_mutual["daily_movement"].distinct(
            "Scheme Code", {"Date": date, "nav": {"$type": "number"}}
        )
        return {int(code) for code in codes}

    def bulk_upsert_daily_movement(self, docs: Iterable[Dict[str, Any]]):
        coll = self.db_mutual["daily_movement"]
        ops = []
        for d in docs:
            key = {
                "Scheme Code": d.get("Scheme Code"),
                "Date": d.get("Date"),
            }
            ops.append(
                UpdateOne(key, {"$set": d}, upsert=True)
            )
        if ops:
            result = coll.bulk_write(ops, ordered=False)
            return result.bulk_api_result
        return {"nUpserted": 0, "nModified": 0}

    def generate_weekly_summary(self):
        """Generate weekly NAV summary for current week"""
        coll = self.db_mutual["daily_movement"]
        summary = self.db_reporting["weekly_nav_summary"]
        merge_fields = ["Year", "WeekOfYear", "SchemeCode"]
        summary.create_index(merge_fields, unique=True)
        now = datetime.now()
        pipeline = [
            {
                "$match": {
                    "$expr": {
                        "$and": [
                            {"$eq": [{"$isoWeekYear": "$Date"}, {"$isoWeekYear": now}]},
                            {"$eq": [{"$isoWeek": "$Date"}, {"$isoWeek": now}]}
                        ]
                    }
                }
            },
            {
                "$group": {
                    "_id": {
                        "year": "$Year",
                        "week": "$Week of Year",
                        "schemeCode": "$Scheme Code"
                    },
                    "openDate": {"$min": "$Date"},
                    "closeDate": {"$max": "$Date"},
                    "high": {"$max": "$nav"},
                    "low": {"$min": "$nav"},
                    "docs": {"$push": "$$ROOT"}
                }
            },
            {
                "$addFields": {
                    "openDoc": {
                        "$first": {
                            "$filter": {
                                "input": "$docs",
                                "as": "doc",
                                "cond": {"$eq": ["$$doc.Date", "$openDate"]}
                            }
                        }
                    },
                    "closeDoc": {
                        "$first": {
                            "$filter": {
                                "input": "$docs",
                                "as": "doc",
                                "cond": {"$eq": ["$$doc.Date", "$closeDate"]}
                            }
                        }
                    }
                }
            },
            {
                "$project": {
                    "Year": "$_id.year",
                    "WeekOfYear": "$_id.week",
                    "SchemeCode": "$_id.schemeCode",
                    "SchemeName": "$closeDoc.Scheme Name",
                    "Open": "$openDoc.nav",
                    "High": "$high",
                    "Low": "$low",
                    "Close": "$closeDoc.nav",
                    "_id": 0
                }
            },
            {
                "$merge": {
                    "into": {
                        "db": summary.database.name,
                        "coll": summary.name
                    },
                    "on": merge_fields,
                    "whenMatched": "replace",
                    "whenNotMatched": "insert"
                }
            }
        ]
        return list(coll.aggregate(pipeline))

