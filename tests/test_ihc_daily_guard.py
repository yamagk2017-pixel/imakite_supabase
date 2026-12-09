"""Regressions: yesterday's manual recovery must never suppress tonight's run."""
import copy
import json
import os
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import ihc_daily_guard as guard


class Database:
    def __init__(self, groups=25):
        self.groups = [f"group-{i:04}" for i in range(groups)]
        self.tables = {"external_ids": [{"group_id": g, "service": "spotify"} for g in self.groups]}

    def save(self, target, *, complete=True):
        for table in ("artist_snapshots", "daily_rankings", "cumulative_rankings", "daily_top20"):
            groups = self.groups[:20] if table == "daily_top20" else self.groups
            if not complete and table != "artist_snapshots":
                continue
            self.tables.setdefault(table, []).extend(
                {"snapshot_date": target, "group_id": g,
                 "created_at": target + "T22:31:00+09:00"} for g in groups)
        if complete:
            self.tables.setdefault("daily_stats", []).append({
                "snapshot_date": target, "created_at": target + "T22:32:00+09:00"})

    def schema(self, name):
        return self

    def table(self, name):
        self.current = self.tables.get(name, [])
        return self

    def select(self, columns):
        return self

    def eq(self, column, value):
        self.current = [r for r in self.current if r.get(column) == value]
        return self

    def order(self, column):
        self.current = sorted(self.current, key=lambda r: r[column])
        return self

    def range(self, start, end):
        self.current = self.current[start:end + 1]
        return self

    def execute(self):
        return SimpleNamespace(data=copy.deepcopy(self.current))


class TargetDates(unittest.TestCase):
    def test_overnight_and_daytime_delays_belong_to_previous_night(self):
        for created in ("2026-12-08T13:30:00Z", "2026-12-08T21:00:00Z",
                        "2026-12-09T00:14:25Z", "2026-12-09T04:00:00Z",
                        "2026-12-09T13:29:59Z"):
            with self.subTest(created=created):
                self.assertEqual(guard.resolve_target("schedule", "", created), "2026-12-08")

    def test_tonight_has_its_own_date_at_2230(self):
        self.assertEqual(guard.scheduled_date("2026-12-09T13:30:00Z"), "2026-12-09")
        self.assertEqual(guard.scheduled_date("2026-12-09T22:30:00+09:00"), "2026-12-09")

    def test_manual_recovery_requires_an_explicit_date(self):
        self.assertEqual(guard.resolve_target("workflow_dispatch", "2026-12-08"), "2026-12-08")
        for value in ("", "2026-12-09\nsnapshot_date=2026-12-08", "20261208", "2026-02-30"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                guard.resolve_target("workflow_dispatch", value)

    def test_missing_or_naive_creation_time_fails_without_guessing_today(self):
        with self.assertRaises(ValueError):
            guard.resolve_target("schedule", "2026-12-09")
        with self.assertRaises(ValueError):
            guard.scheduled_date("2026-12-09T13:30:00")

    def test_upstream_date_is_preserved_even_when_a_later_snapshot_exists(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "target.json"
            with patch.dict(os.environ, {"GITHUB_RUN_ID": "123"}):
                guard.write_target("2026-12-08", path)
            self.assertEqual(guard.read_target(path, "123"), ("2026-12-08", False))
            with self.assertRaises(ValueError):
                guard.read_target(path, "456")

    def test_forced_snapshot_propagates_explicit_recalculation_to_ranking(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "target.json"
            with patch.dict(os.environ, {"GITHUB_RUN_ID": "123"}):
                guard.write_target("2026-12-08", path, force=True)
            self.assertEqual(guard.read_target(path, "123"), ("2026-12-08", True))
            payload = json.loads(path.read_text())
            payload["force_rerun"] = "false"
            path.write_text(json.dumps(payload))
            with self.assertRaises(ValueError):
                guard.read_target(path, "123")

    def test_retry_uses_original_run_creation_time_and_transmits_force(self):
        with tempfile.TemporaryDirectory() as directory:
            manifest = Path(directory) / "target.json"
            output = Path(directory) / "output"
            env = {"GITHUB_EVENT_NAME": "schedule", "GITHUB_OUTPUT": str(output),
                   "GITHUB_RUN_ID": "123", "FORCE_RERUN": "false", "SNAPSHOT_DATE": ""}
            with patch.dict(os.environ, env), patch.object(sys, "argv", [
                "guard", "plan", "--manifest", str(manifest)
            ]), patch.object(guard, "github_run_created_at", return_value="2026-12-09T00:14:25Z"):
                guard.main()
            self.assertIn("snapshot_date=2026-12-08\n", output.read_text())
            self.assertEqual(guard.read_target(manifest, "123"), ("2026-12-08", False))


class Recovery(unittest.TestCase):
    def setUp(self):
        clock = patch.object(guard, "datetime", wraps=datetime)
        mocked = clock.start()
        mocked.now.return_value = datetime.fromisoformat("2026-12-09T22:31:00+09:00")
        self.addCleanup(clock.stop)

    def test_manual_yesterday_skips_delayed_run_but_tonight_still_collects(self):
        db = Database()
        db.save("2026-12-08")  # Successful manual recovery.
        runner = Mock()
        delayed = guard.scheduled_date("2026-12-09T04:00:00Z")
        self.assertEqual(guard.run_guarded(db, delayed, "snapshot", runner=runner), "skipped")
        self.assertEqual(guard.run_guarded(db, delayed, "ranking", runner=runner), "skipped")
        runner.assert_not_called()

        tonight = guard.scheduled_date("2026-12-09T13:30:00Z")
        runner.side_effect = lambda *args, **kwargs: db.save(tonight, complete=False)
        self.assertEqual(guard.run_guarded(db, tonight, "snapshot", runner=runner), "completed")
        self.assertEqual(runner.call_args.kwargs["env"]["SNAPSHOT_DATE"], "2026-12-09")

    def test_complete_snapshots_are_preserved_when_ranking_failed(self):
        db = Database()
        db.save("2026-12-08", complete=False)
        runner = Mock()
        self.assertEqual(guard.run_guarded(db, "2026-12-08", "snapshot", runner=runner), "skipped")
        runner.assert_not_called()
        def finish(*args, **kwargs):
            self.assertEqual(kwargs["env"]["SNAPSHOT_DATE"], "2026-12-08")
            self.assertEqual(kwargs["env"]["RESET_DAILY_TOP20"], "true")
            db.tables.pop("artist_snapshots")
            db.save("2026-12-08")
        runner.side_effect = finish
        self.assertEqual(guard.run_guarded(db, "2026-12-08", "ranking", runner=runner), "completed")

    def test_old_morning_rows_cannot_suppress_tonights_collection(self):
        db = Database()
        db.save("2026-12-09")
        for row in db.tables["artist_snapshots"]:
            row["created_at"] = "2026-12-09T09:19:27+09:00"
        self.assertFalse(guard.is_complete(guard.daily_state(db, "2026-12-09")))
        def recollect(*args, **kwargs):
            for row in db.tables["artist_snapshots"]:
                row["created_at"] = "2026-12-09T22:31:30+09:00"
        runner = Mock(side_effect=recollect)
        self.assertEqual(guard.run_guarded(db, "2026-12-09", "snapshot", runner=runner), "completed")
        runner.assert_called_once()
        # Even if morning derived rows existed, refreshing the source alone
        # cannot cause ranking recovery to mistake them for tonight's results.
        self.assertFalse(guard.is_complete(guard.daily_state(db, "2026-12-09")))

    def test_manual_collection_before_tonights_slot_cannot_mark_it_completed(self):
        db = Database()
        runner = Mock()
        with self.assertRaisesRegex(ValueError, "slot has not started"):
            guard.run_guarded(db, "2026-12-10", "snapshot", runner=runner)
        runner.assert_not_called()

    def test_partial_source_is_recollected_and_cannot_be_ranked(self):
        db = Database()
        db.save("2026-12-08", complete=False)
        db.tables["artist_snapshots"].pop()
        runner = Mock()
        with self.assertRaisesRegex(RuntimeError, "snapshots are incomplete"):
            guard.run_guarded(db, "2026-12-08", "ranking", runner=runner)
        runner.assert_not_called()
        def finish(*args, **kwargs):
            db.tables.pop("artist_snapshots")
            db.save("2026-12-08", complete=False)
        runner.side_effect = finish
        self.assertEqual(guard.run_guarded(db, "2026-12-08", "snapshot", runner=runner), "completed")

    def test_partial_derived_tables_do_not_count_as_completed(self):
        for table in ("daily_rankings", "cumulative_rankings", "daily_top20", "daily_stats"):
            with self.subTest(table=table):
                db = Database()
                db.save("2026-12-08")
                db.tables[table].pop()
                self.assertFalse(guard.is_complete(guard.daily_state(db, "2026-12-08")))

    def test_equal_counts_with_wrong_group_ids_are_incomplete(self):
        db = Database()
        db.save("2026-12-08")
        db.tables["daily_rankings"][0]["group_id"] = "wrong-group"
        self.assertFalse(guard.is_complete(guard.daily_state(db, "2026-12-08")))

    def test_derived_tables_older_than_refreshed_source_require_ranking_recovery(self):
        for table in ("daily_rankings", "cumulative_rankings", "daily_top20", "daily_stats"):
            with self.subTest(table=table):
                db = Database()
                db.save("2026-12-08")
                db.tables[table][0]["created_at"] = "2026-12-08T13:30:00+00:00"
                self.assertFalse(guard.is_complete(guard.daily_state(db, "2026-12-08")))

    def test_source_times_are_compared_as_instants_across_timezones(self):
        db = Database()
        db.save("2026-12-08")
        db.tables["artist_snapshots"][0]["created_at"] = "2026-12-08T13:30:30Z"
        self.assertTrue(guard.is_complete(guard.daily_state(db, "2026-12-08")))

    def test_existing_future_snapshot_cannot_redirect_a_manual_ranking(self):
        db = Database()
        db.save("2026-12-08", complete=False)
        db.save("2026-12-09", complete=False)
        def finish(*args, **kwargs):
            self.assertEqual(kwargs["env"]["SNAPSHOT_DATE"], "2026-12-08")
            db.save("2026-12-08")
        guard.run_guarded(db, "2026-12-08", "ranking", runner=finish)
        self.assertFalse(guard.is_complete(guard.daily_state(db, "2026-12-09")))

    def test_failed_job_propagates_failure_and_incomplete_success_is_rejected(self):
        db = Database()
        with self.assertRaises(subprocess.CalledProcessError):
            guard.run_guarded(db, "2026-12-09", "snapshot", runner=Mock(
                side_effect=subprocess.CalledProcessError(1, "snapshot")))
        with self.assertRaisesRegex(RuntimeError, "without complete saved data"):
            guard.run_guarded(db, "2026-12-09", "snapshot", runner=Mock())

    def test_completed_history_is_preserved_after_new_group_registration(self):
        db = Database()
        db.save("2026-12-08")
        db.tables["external_ids"].append({"group_id": "new", "service": "spotify"})
        self.assertEqual(guard.run_guarded(db, "2026-12-08", "snapshot", runner=Mock()), "skipped")

    def test_more_than_1000_groups_and_small_top20_are_supported(self):
        for count in (3, 1005):
            with self.subTest(count=count):
                db = Database(count)
                db.save("2026-12-08")
                self.assertTrue(guard.is_complete(guard.daily_state(db, "2026-12-08")))

    def test_explicit_force_can_recalculate_completed_rankings(self):
        db = Database()
        db.save("2026-12-08")
        runner = Mock()
        self.assertEqual(guard.run_guarded(db, "2026-12-08", "ranking", force=True, runner=runner), "completed")
        runner.assert_called_once()


if __name__ == "__main__":
    unittest.main()
