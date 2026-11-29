import unittest
from datetime import datetime
from unittest.mock import Mock, patch

from amfi_job import job
from amfi_job.db import DB


class CleanupTests(unittest.TestCase):
    def setUp(self):
        config_patch = patch.object(job.Config, "from_env")
        config_patch.start()
        self.addCleanup(config_patch.stop)
        db_patch = patch.object(job, "DB")
        self.db = db_patch.start().return_value
        self.addCleanup(db_patch.stop)
        process_patch = patch.object(job, "_process_date_range", return_value=[])
        self.process = process_patch.start()
        self.addCleanup(process_patch.stop)
        clock_patch = patch.object(job, "datetime", wraps=datetime)
        clock_patch.start().now.return_value = datetime(2026, 11, 10, 12)
        self.addCleanup(clock_patch.stop)

    def test_flag_deletes_before_resuming_and_generates_summary(self):
        self.db.get_latest_date_from_daily_movement.side_effect = [
            datetime(2026, 11, 9, 15), datetime(2026, 11, 7)
        ]
        job.run_once(verbose=False, delete_last_2_days=True)
        self.db.delete_daily_movement_range.assert_called_once_with(
            datetime(2026, 11, 8), datetime(2026, 11, 10)
        )
        self.process.assert_called_once_with(
            datetime(2026, 11, 8), datetime(2026, 11, 9, 12), False
        )
        self.db.generate_weekly_summary.assert_called_once_with()

    def test_deleted_range_is_reloaded_when_cleanup_empties_collection(self):
        self.db.get_latest_date_from_daily_movement.side_effect = [
            datetime(2026, 11, 5), None
        ]
        job.run_once(verbose=False, delete_last_2_days=True)
        self.process.assert_called_once_with(
            datetime(2026, 11, 4), datetime(2026, 11, 9, 12), False
        )

    def test_empty_collection_skips_deletion(self):
        self.db.get_latest_date_from_daily_movement.return_value = None
        job.run_once(verbose=False, delete_last_2_days=True)
        self.db.delete_daily_movement_range.assert_not_called()
        self.process.assert_called_once_with(
            datetime(2026, 11, 9, 12), datetime(2026, 11, 9, 12), False
        )

    def test_default_run_does_not_delete(self):
        self.db.get_latest_date_from_daily_movement.return_value = datetime(2026, 11, 8)
        job.run_once(verbose=False)
        self.db.delete_daily_movement_range.assert_not_called()
        self.process.assert_called_once_with(
            datetime(2026, 11, 9), datetime(2026, 11, 9, 12), False
        )

    def test_up_to_date_daily_data_still_retries_weekly_summary(self):
        self.db.get_latest_date_from_daily_movement.return_value = datetime(2026, 11, 9)
        job.run_once(verbose=False)
        self.process.assert_not_called()
        self.db.generate_weekly_summary.assert_called_once_with()

    def test_deletion_failure_stops_processing(self):
        self.db.get_latest_date_from_daily_movement.return_value = datetime(2026, 11, 9)
        self.db.delete_daily_movement_range.side_effect = RuntimeError("delete failed")
        with self.assertRaisesRegex(RuntimeError, "delete failed"):
            job.run_once(verbose=False, delete_last_2_days=True)
        self.process.assert_not_called()
        self.db.generate_weekly_summary.assert_not_called()

    def test_database_deletion_uses_bounded_date_filter(self):
        database = DB.__new__(DB)
        database.db_mutual = Mock()
        collection = database.db_mutual.__getitem__ = Mock(return_value=Mock())
        collection.return_value.delete_many.return_value.deleted_count = 7
        start_date = datetime(2026, 11, 8)
        end_date = datetime(2026, 11, 10)
        self.assertEqual(database.delete_daily_movement_range(start_date, end_date), 7)
        collection.assert_called_once_with("daily_movement")
        collection.return_value.delete_many.assert_called_once_with(
            {"Date": {"$gte": start_date, "$lt": end_date}}
        )


class WeeklySummaryTests(unittest.TestCase):
    def test_unique_index_matches_merge_keys_and_target(self):
        database = DB.__new__(DB)
        source = Mock()
        source.aggregate.return_value = []
        target = Mock()
        target.name = "weekly_nav_summary"
        target.database.name = "custom_reporting"
        database.db_mutual = {"daily_movement": source}
        database.db_reporting = {"weekly_nav_summary": target}
        operations = Mock()
        operations.attach_mock(target.create_index, "create_index")
        operations.attach_mock(source.aggregate, "aggregate")

        database.generate_weekly_summary()

        keys = ["Year", "WeekOfYear", "SchemeCode"]
        target.create_index.assert_called_once_with(keys, unique=True)
        self.assertEqual([call[0] for call in operations.mock_calls], ["create_index", "aggregate"])
        pipeline = source.aggregate.call_args.args[0]
        merge = pipeline[-1]["$merge"]
        self.assertEqual(merge["on"], keys)
        self.assertEqual(merge["into"], {"db": "custom_reporting", "coll": "weekly_nav_summary"})
        self.assertEqual(list(pipeline[1]["$group"]["_id"].values()),
                         ["$Year", "$Week of Year", "$Scheme Code"])


if __name__ == "__main__":
    unittest.main()
