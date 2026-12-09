"""Keep delayed daily runs in the correct 22:30 JST slot and resume safely.

Workflow jobs must hold the shared ihc-daily-<date> concurrency group while
checking state and writing. This module does not provide a process-local lock.
"""
import argparse
import json
import os
import subprocess
import sys
import urllib.request
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

JST = ZoneInfo("Asia/Tokyo")
PAGE_SIZE = 1000


def validate_date(value):
    parsed = date.fromisoformat(value)
    if value != parsed.isoformat():
        raise ValueError("snapshot_date must use YYYY-MM-DD")
    return value


def scheduled_date(created_at):
    """Pin the last 22:30 JST slot at run creation, including queued retries.

    GitHub's schedule payload has no nominal occurrence timestamp. Using the
    most recent scheduled boundary handles overnight/daytime delays without
    claiming to reconstruct occurrences delayed by a full day or more.
    """
    created = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
    if created.tzinfo is None:
        raise ValueError("Workflow creation time must include a timezone")
    local = created.astimezone(JST)
    boundary = local.replace(hour=22, minute=30, second=0, microsecond=0)
    return (local.date() - timedelta(days=local < boundary)).isoformat()


def resolve_target(event_name, explicit_date, created_at=None):
    if event_name == "schedule":
        if not created_at:
            raise ValueError("Scheduled runs require their original creation time")
        return scheduled_date(created_at)
    if event_name == "workflow_dispatch":
        if not explicit_date:
            raise ValueError("Manual runs require an explicit snapshot_date")
        return validate_date(explicit_date)
    raise ValueError(f"Unsupported event: {event_name}")


def slot_start(target):
    return datetime.combine(date.fromisoformat(target), time(22, 30), tzinfo=JST)


def github_run_created_at():
    repo = os.environ["GITHUB_REPOSITORY"]
    run_id = os.environ["GITHUB_RUN_ID"]
    request = urllib.request.Request(
        f"https://api.github.com/repos/{repo}/actions/runs/{run_id}",
        headers={
            "Authorization": "Bearer " + os.environ["GITHUB_TOKEN"],
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        },
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)["created_at"]


def write_target(target, path, force=False):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({
        "snapshot_date": target,
        "snapshot_run_id": os.environ.get("GITHUB_RUN_ID"),
        "force_rerun": force,
    }) + "\n")


def read_target(path, expected_run_id):
    payload = json.loads(Path(path).read_text())
    if str(payload.get("snapshot_run_id")) != str(expected_run_id):
        raise ValueError("Target manifest does not belong to the source snapshot run")
    if not isinstance(payload.get("force_rerun", False), bool):
        raise ValueError("force_rerun in the manifest must be a boolean")
    return validate_date(payload["snapshot_date"]), payload.get("force_rerun", False)


def rows(client, schema, table, column, value, select="group_id"):
    result = []
    # A stable order is required when the daily group count exceeds 1000.
    order = "snapshot_date" if table == "daily_stats" else "group_id"
    for start in range(0, 1_000_000, PAGE_SIZE):
        batch = (client.schema(schema).table(table).select(select)
                 .eq(column, value).order(order)
                 .range(start, start + PAGE_SIZE - 1).execute()).data or []
        result.extend(batch)
        if len(batch) < PAGE_SIZE:
            return result
    raise RuntimeError("Daily state exceeded the pagination limit")


def daily_state(client, target):
    state = {}
    snapshots = rows(client, "ihc", "artist_snapshots", "snapshot_date", target,
                     "group_id,created_at")
    state["artist_snapshots"] = {r["group_id"] for r in snapshots}
    # Old delayed workflows sometimes saved morning data under today's date.
    # Such rows must not suppress today's real 22:30 collection.
    state["valid_slot"] = bool(snapshots) and all(
        r.get("created_at") and datetime.fromisoformat(
            r["created_at"].replace("Z", "+00:00")) >= slot_start(target)
        for r in snapshots
    )
    source_time = max((datetime.fromisoformat(r["created_at"].replace("Z", "+00:00"))
                       for r in snapshots if r.get("created_at")), default=None)
    state["derived_current"] = True
    for table in ("daily_rankings", "cumulative_rankings", "daily_top20"):
        records = rows(client, "ihc", table, "snapshot_date", target, "group_id,created_at")
        state[table] = {r["group_id"] for r in records}
        state["derived_current"] = state["derived_current"] and all(
            source_time and r.get("created_at") and datetime.fromisoformat(
                r["created_at"].replace("Z", "+00:00")) >= source_time for r in records)
    stats = rows(client, "ihc", "daily_stats", "snapshot_date", target, "snapshot_date,created_at")
    state["stats_count"] = len(stats)
    state["derived_current"] = state["derived_current"] and all(
        source_time and r.get("created_at") and datetime.fromisoformat(
            r["created_at"].replace("Z", "+00:00")) >= source_time for r in stats)
    return state


def is_complete(state):
    source = state["artist_snapshots"]
    return bool(source) and state["valid_slot"] and state["derived_current"] and (
        state["daily_rankings"] == source
        and state["cumulative_rankings"] == source
        and state["stats_count"] == 1
        and len(state["daily_top20"]) == min(20, len(source))
        and state["daily_top20"] <= source
    )


def snapshot_is_ready(client, state):
    # Completed historical dates remain complete when new groups are registered.
    if is_complete(state):
        return True
    if not state["valid_slot"]:
        return False
    expected = {r["group_id"] for r in rows(
        client, "imd", "external_ids", "service", "spotify")}
    return bool(expected) and state["artist_snapshots"] == expected


def report(target, message):
    line = f"{target}: {message}"
    print(line, flush=True)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as handle:
            handle.write(line + "\n\n")


def run_guarded(client, target, stage, force=False, runner=subprocess.run):
    validate_date(target)
    if stage not in ("snapshot", "ranking"):
        raise ValueError("Unknown daily stage")
    if datetime.now(JST) < slot_start(target):
        raise ValueError(f"{target}: the 22:30 JST slot has not started yet")
    state = daily_state(client, target)
    if not force and (is_complete(state) or (
        stage == "snapshot" and snapshot_is_ready(client, state)
    )):
        report(target, f"{stage} already saved; skipped without changing this date")
        return "skipped"
    if stage == "ranking" and not snapshot_is_ready(client, state):
        raise RuntimeError(f"{target}: snapshots are incomplete; run snapshot recovery first")

    env = dict(os.environ, SNAPSHOT_DATE=target)
    if stage == "ranking":
        # Default recovery to removing an obsolete Top20 roster, while keeping
        # the explicit manual workflow option available.
        env["RESET_DAILY_TOP20"] = env.get("RESET_DAILY_TOP20") or "true"
    script = Path(__file__).with_name(f"ihc_{stage}_job.py")
    runner([sys.executable, str(script)], env=env, check=True)
    state = daily_state(client, target)
    ready = snapshot_is_ready(client, state) if stage == "snapshot" else is_complete(state)
    if not ready:
        raise RuntimeError(f"{target}: {stage} returned without complete saved data")
    report(target, f"{stage} completed and verified")
    return "completed"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=("plan", "snapshot", "ranking"))
    parser.add_argument("--manifest")
    parser.add_argument("--source-run-id")
    args = parser.parse_args()
    force = os.getenv("FORCE_RERUN", "").lower() == "true"
    if args.stage == "plan":
        if args.source_run_id:
            target, force = read_target(args.manifest, args.source_run_id)
        else:
            event = os.environ["GITHUB_EVENT_NAME"]
            target = resolve_target(
                event, os.getenv("SNAPSHOT_DATE", "").strip(),
                github_run_created_at() if event == "schedule" else None,
            )
            if args.manifest:
                write_target(target, args.manifest, force)
        with open(os.environ["GITHUB_OUTPUT"], "a") as handle:
            handle.write(f"snapshot_date={target}\n")
            handle.write(f"force_rerun={str(force).lower()}\n")
        report(target, "target pinned before waiting for the daily concurrency group")
        return

    # Keep date planning dependency-free; the job steps install these libraries.
    from supabase import create_client
    client = create_client(os.environ["SUPABASE_URL"], os.environ["SUPABASE_SERVICE_ROLE_KEY"])
    run_guarded(client, os.environ["SNAPSHOT_DATE"], args.stage, force=force)


if __name__ == "__main__":
    main()
