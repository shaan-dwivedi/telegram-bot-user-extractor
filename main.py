"""Sequential Telegram user ID extractor using updates.getDifference method.

Appends newly discovered user IDs to disk and fsyncs before atomically saving
the PTS checkpoint so that interrupted runs can resume without losing IDs or skipping
unrecoverable history gaps.

Make sure to accounts with proper authorization and access. 
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from pathlib import Path
from typing import Any

try:
    asyncio.get_event_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())

from pyrogram import Client
from pyrogram.errors import FloodWait
from pyrogram.raw import functions, types


class HistoryGapError(RuntimeError):
    """Telegram reported DifferenceTooLong and the gap cannot be safely bridged."""


def load_dotenv_if_present(env_path: Path = Path(".env")) -> None:
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip("'\"")
        if key and key not in os.environ:
            os.environ[key] = val


def require_env(name: str) -> str:
    val = os.environ.get(name, "").strip()
    if not val:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return val


def parse_bool(val: str, default: bool = False) -> bool:
    cleaned = val.strip().lower()
    if not cleaned:
        return default
    return cleaned in {"1", "true", "yes", "on"}


def atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    try:
        with tmp_path.open("w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    finally:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass


def load_existing_ids(path: Path) -> set[int]:
    if not path.exists():
        return set()

    text = path.read_text(encoding="utf-8").strip()
    if not text:
        return set()

    ids: set[int] = set()
    if text.startswith("["):
        items = json.loads(text)
        if not isinstance(items, list):
            raise ValueError(f"Expected a JSON list in {path}")
        for entry in items:
            if isinstance(entry, dict) and "user_id" in entry:
                try:
                    uid = int(entry["user_id"])
                except (TypeError, ValueError):
                    continue
                if uid > 0:
                    ids.add(uid)
        return ids

    for line in text.splitlines():
        try:
            uid = int(line.strip())
        except (TypeError, ValueError):
            continue
        if uid > 0:
            ids.add(uid)
    return ids


def migrate_legacy_ids(path: Path, ids: set[int]) -> None:
    if not path.exists():
        return
    if not path.read_text(encoding="utf-8").lstrip().startswith("["):
        return

    body = "".join(f"{uid}\n" for uid in sorted(ids))
    tmp_path = path.with_name(f"{path.name}.{os.getpid()}.migration.tmp")
    try:
        with tmp_path.open("w", encoding="utf-8") as fh:
            fh.write(body)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    finally:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass


def append_ids(fh, new_ids: list[int]) -> None:
    if not new_ids:
        return
    fh.writelines(f"{uid}\n" for uid in new_ids)
    fh.flush()
    os.fsync(fh.fileno())


async def fetch_difference(
    app: Client,
    pts: int,
    qts: int,
    date: int,
    pts_limit: int,
    timeout: int,
    max_attempts: int,
    retry_base: float,
    retry_max: float,
) -> Any:
    for attempt in range(max_attempts):
        try:
            req = functions.updates.GetDifference(
                pts=pts,
                date=date,
                qts=qts,
                pts_total_limit=pts_limit,
            )
            return await asyncio.wait_for(app.invoke(req), timeout=timeout)
        except FloodWait as exc:
            sleep_for = float(exc.value) + 1.0
            print(f"  FloodWait: sleeping {sleep_for:.1f}s")
            await asyncio.sleep(sleep_for)
        except (asyncio.TimeoutError, OSError, ConnectionError) as exc:
            if attempt == max_attempts - 1:
                raise RuntimeError(
                    f"GetDifference failed after {max_attempts} attempts ({type(exc).__name__})"
                ) from exc
            backoff = min(retry_base * (2**attempt), retry_max)
            print(
                f"  {type(exc).__name__} on attempt {attempt + 1}/{max_attempts}; "
                f"retrying in {backoff:.1f}s"
            )
            await asyncio.sleep(backoff)

    raise RuntimeError("Retry attempts exhausted")


async def probe_pts(
    app: Client,
    pts: int,
    qts: int,
    date: int,
    pts_limit: int,
    timeout: int,
    max_attempts: int,
    retry_base: float,
    retry_max: float,
) -> str:
    res = await fetch_difference(
        app, pts, qts, date, pts_limit, timeout, max_attempts, retry_base, retry_max
    )
    kind = type(res).__name__
    if kind in {"Difference", "DifferenceSlice", "DifferenceEmpty", "DifferenceTooLong"}:
        return kind
    raise RuntimeError(f"Unexpected response during boundary check: {kind}")


async def find_start_pts(
    app: Client,
    latest_pts: int,
    latest_qts: int,
    latest_date: int,
    pts_limit: int,
    timeout: int,
    max_attempts: int,
    retry_base: float,
    retry_max: float,
) -> int:
    if latest_pts <= 1:
        return latest_pts

    if (
        await probe_pts(
            app, 1, latest_qts, latest_date, pts_limit, timeout, max_attempts, retry_base, retry_max
        )
        != "DifferenceTooLong"
    ):
        print("  PTS 1 is accepted.")
        return 1

    print("  PTS 1 is too old; binary-searching for an accepted PTS...")
    lo, hi = 1, latest_pts
    candidate = latest_pts

    while lo <= hi:
        mid = (lo + hi) // 2
        status = await probe_pts(
            app, mid, latest_qts, latest_date, pts_limit, timeout, max_attempts, retry_base, retry_max
        )
        print(f"  Probe {mid:,} -> {status}")
        if status == "DifferenceTooLong":
            lo = mid + 1
        else:
            candidate = mid
            hi = mid - 1

    confirm = await probe_pts(
        app, candidate, latest_qts, latest_date, pts_limit, timeout, max_attempts, retry_base, retry_max
    )
    if confirm == "DifferenceTooLong":
        raise RuntimeError("Boundary PTS was not stable on re-check; aborting.")

    print(f"  Using starting PTS: {candidate:,}")
    return candidate


def extract_user_ids(diff: Any, include_bots: bool = False) -> set[int]:
    ids: set[int] = set()
    bot_ids: set[int] = set()

    for user in getattr(diff, "users", ()) or ():
        if isinstance(user, types.User) and int(user.id) > 0:
            uid = int(user.id)
            ids.add(uid)
            if bool(getattr(user, "bot", False)):
                bot_ids.add(uid)

    for upd in getattr(diff, "other_updates", ()) or ():
        uid = getattr(upd, "user_id", None)
        if isinstance(uid, int) and uid > 0:
            ids.add(uid)

    for msg in getattr(diff, "new_messages", ()) or ():
        for attr in ("from_id", "peer_id"):
            peer = getattr(msg, attr, None)
            uid = getattr(peer, "user_id", None)
            if isinstance(uid, int) and uid > 0:
                ids.add(uid)

    if not include_bots:
        ids.difference_update(bot_ids)

    return ids


def load_checkpoint(path: Path) -> dict[str, int] | None:
    if not path.exists():
        return None
    raw = json.loads(path.read_text(encoding="utf-8"))
    keys = ("pts", "qts", "date", "target_pts", "account_id")
    if not isinstance(raw, dict) or any(k not in raw for k in keys):
        raise ValueError(f"Malformed checkpoint file: {path}")

    ckpt = {k: int(raw[k]) for k in keys}
    if min(ckpt["pts"], ckpt["qts"], ckpt["date"], ckpt["target_pts"]) < 0:
        raise ValueError("Checkpoint contains negative values.")
    if ckpt["pts"] > ckpt["target_pts"]:
        raise ValueError("Checkpoint pts exceeds target_pts.")
    return ckpt


def save_checkpoint(
    path: Path,
    pts: int,
    qts: int,
    date: int,
    target_pts: int,
    account_id: int,
) -> None:
    atomic_write_json(
        path,
        {
            "pts": pts,
            "qts": qts,
            "date": date,
            "target_pts": target_pts,
            "account_id": account_id,
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        },
    )


async def run_loop(
    app: Client,
    out_fh,
    seen_ids: set[int],
    checkpoint: dict[str, int] | None,
    account_id: int,
    checkpoint_path: Path,
    pts_limit: int,
    timeout: int,
    max_attempts: int,
    retry_base: float,
    retry_max: float,
    include_bots: bool,
) -> dict[str, Any]:
    state = await app.invoke(functions.updates.GetState())
    cur_pts = int(state.pts)
    cur_qts = int(state.qts)
    cur_date = int(state.date)

    if checkpoint is None:
        print("\n[1/2] Locating recoverable start PTS...")
        pts = await find_start_pts(
            app, cur_pts, cur_qts, cur_date, pts_limit, timeout, max_attempts, retry_base, retry_max
        )
        qts, date = cur_qts, cur_date
        target_pts = cur_pts
        save_checkpoint(checkpoint_path, pts, qts, date, target_pts, account_id)
    else:
        if checkpoint["account_id"] != account_id:
            raise RuntimeError("Checkpoint account_id does not match current bot account.")
        pts = checkpoint["pts"]
        qts = checkpoint["qts"]
        date = checkpoint["date"]
        target_pts = max(checkpoint["target_pts"], cur_pts)
        if pts > cur_pts:
            raise RuntimeError("Checkpoint pts is ahead of current server pts.")
        print(f"\n[Resume] From PTS {pts:,} to target {target_pts:,}.")
        save_checkpoint(checkpoint_path, pts, qts, date, target_pts, account_id)

    print(f"[2/2] Fetching updates from PTS {pts:,} -> {target_pts:,}")

    req_count = 0
    saved_batches = 0
    added_this_run = 0
    t0 = time.monotonic()
    last_log = t0

    while pts < target_pts:
        diff = await fetch_difference(
            app, pts, qts, date, pts_limit, timeout, max_attempts, retry_base, retry_max
        )
        req_count += 1
        kind = type(diff).__name__

        if kind == "DifferenceTooLong":
            gap_pts = int(getattr(diff, "pts", 0))
            raise HistoryGapError(
                f"DifferenceTooLong at PTS {pts:,} (server pts={gap_pts:,}). "
                "Stopping without advancing checkpoint."
            )

        if kind == "DifferenceEmpty":
            print(f"  DifferenceEmpty at PTS {pts:,}; stopping loop.")
            break

        if kind not in {"Difference", "DifferenceSlice"}:
            raise RuntimeError(f"Unhandled GetDifference response type: {kind}")

        fresh = sorted(extract_user_ids(diff, include_bots=include_bots) - seen_ids)
        if fresh:
            # Write and fsync IDs first so a crash before checkpointing replays the batch.
            append_ids(out_fh, fresh)
            seen_ids.update(fresh)
            added_this_run += len(fresh)
            saved_batches += 1

        next_state = diff.intermediate_state if kind == "DifferenceSlice" else diff.state
        next_pts = int(next_state.pts)
        next_qts = int(next_state.qts)
        next_date = int(next_state.date)

        if next_pts < pts:
            raise RuntimeError(f"PTS regressed from {pts:,} to {next_pts:,} in {kind}.")
        if next_pts == pts and kind == "DifferenceSlice":
            raise RuntimeError("DifferenceSlice returned unchanged PTS; aborting.")

        pts, qts, date = next_pts, next_qts, next_date
        save_checkpoint(checkpoint_path, pts, qts, date, target_pts, account_id)

        now = time.monotonic()
        if now - last_log >= 5.0:
            elapsed = now - t0
            print(
                f"  PTS {pts:,}/{target_pts:,} | total IDs {len(seen_ids):,} | "
                f"+{added_this_run:,} this run | {req_count:,} reqs | {elapsed:.1f}s"
            )
            last_log = now

    elapsed = time.monotonic() - t0
    return {
        "requests": req_count,
        "new_ids_this_run": added_this_run,
        "unique_ids_total": len(seen_ids),
        "batches_with_new_ids": saved_batches,
        "elapsed_seconds": round(elapsed, 2),
        "requests_per_second": round(req_count / elapsed, 3) if elapsed else 0,
        "unique_ids_per_second_this_run": round(added_this_run / elapsed, 3) if elapsed else 0,
        "pts_final": pts,
        "pts_target": target_pts,
    }


async def main() -> None:
    load_dotenv_if_present()

    api_id_str = require_env("TG_API_ID")
    try:
        api_id = int(api_id_str)
    except ValueError as exc:
        raise RuntimeError("TG_API_ID must be an integer.") from exc

    api_hash = require_env("TG_API_HASH")
    bot_token = require_env("TG_BOT_TOKEN")

    output_dir = Path(os.environ.get("OUTPUT_DIR", "./output").strip() or "./output")
    session_dir = Path(os.environ.get("SESSION_DIR", "./sessions").strip() or "./sessions")
    session_name = os.environ.get("SESSION_NAME", "extractor").strip() or "extractor"

    pts_limit = max(1, int(os.environ.get("PTS_TOTAL_LIMIT", "2000000000").strip() or "2000000000"))
    timeout = max(1, int(os.environ.get("REQUEST_TIMEOUT_SECONDS", "45").strip() or "45"))
    max_attempts = max(1, int(os.environ.get("MAX_REQUEST_ATTEMPTS", "5").strip() or "5"))
    retry_base = max(0.1, float(os.environ.get("RETRY_BASE_SECONDS", "2").strip() or "2"))
    retry_max = max(0.1, float(os.environ.get("RETRY_MAX_SECONDS", "30").strip() or "30"))
    include_bots = parse_bool(os.environ.get("INCLUDE_BOT_ACCOUNTS", ""), default=False)

    users_file = output_dir / "all_users.txt"
    ckpt_file = output_dir / "extraction_checkpoint.json"
    stats_file = output_dir / "extraction_stats.json"

    output_dir.mkdir(parents=True, exist_ok=True)
    session_dir.mkdir(parents=True, exist_ok=True)

    print("Telegram Bot User Extractor")
    print(f"Output directory: {output_dir.resolve()}")

    seen_ids = load_existing_ids(users_file)
    migrate_legacy_ids(users_file, seen_ids)
    if seen_ids:
        print(f"Loaded {len(seen_ids):,} existing IDs from {users_file.name}")

    checkpoint = load_checkpoint(ckpt_file)

    status = "failed"
    err_msg: str | None = None
    stats: dict[str, Any] = {}
    t_start = time.monotonic()
    session_target = str(session_dir / session_name)

    try:
        async with Client(
            session_target,
            api_id=api_id,
            api_hash=api_hash,
            bot_token=bot_token,
        ) as app:
            me = await app.get_me()
            print(f"Logged in as @{me.username or me.id}")

            with users_file.open("a", encoding="utf-8") as out_fh:
                try:
                    stats = await run_loop(
                        app=app,
                        out_fh=out_fh,
                        seen_ids=seen_ids,
                        checkpoint=checkpoint,
                        account_id=int(me.id),
                        checkpoint_path=ckpt_file,
                        pts_limit=pts_limit,
                        timeout=timeout,
                        max_attempts=max_attempts,
                        retry_base=retry_base,
                        retry_max=retry_max,
                        include_bots=include_bots,
                    )
                    status = "completed"
                except HistoryGapError as exc:
                    status = "incomplete_history"
                    err_msg = str(exc)
                    print(f"\nStopped due to history gap: {err_msg}")
    except KeyboardInterrupt:
        status = "interrupted"
        err_msg = "Interrupted by user; checkpoint preserved."
        raise
    except Exception as exc:
        status = "failed"
        err_msg = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        total_elapsed = time.monotonic() - t_start
        report = {
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
            "version": "3",
            "status": status,
            "unique_user_ids_total": len(seen_ids),
            "requests": stats.get("requests", 0),
            "new_ids_this_run": stats.get("new_ids_this_run", 0),
            "batches_with_new_ids": stats.get("batches_with_new_ids", 0),
            "elapsed_seconds": round(stats.get("elapsed_seconds", total_elapsed), 2),
            "requests_per_second": stats.get("requests_per_second", 0),
            "new_ids_per_second": stats.get("unique_ids_per_second_this_run", 0),
            "pts_final": stats.get("pts_final"),
            "pts_target": stats.get("pts_target"),
            "error": err_msg,
            "limitations": [
                "Only IDs exposed by recoverable updates.getDifference results are collected.",
                "DifferenceTooLong means an update-history gap exists; this run stops rather than skipping it.",
                "This does not enumerate all group members or every historical user.",
                "A user ID does not imply permission or ability to message that user.",
            ],
        }
        try:
            atomic_write_json(stats_file, report)
        except Exception as exc:
            print(f"Failed to write stats file: {type(exc).__name__}: {exc}")

        print("\n--- Run Summary ---")
        print(f"Status     : {status}")
        print(f"Total IDs  : {len(seen_ids):,}")
        print(f"New IDs    : {stats.get('new_ids_this_run', 0):,}")
        print(f"Requests   : {stats.get('requests', 0):,}")
        print(f"Elapsed    : {total_elapsed:.1f}s")
        if err_msg:
            print(f"Error      : {err_msg}")
        print(f"Users file : {users_file}")
        print(f"Checkpoint : {ckpt_file}")
        print(f"Stats file : {stats_file}")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopped.")
    except Exception as exc:
        print(f"\nFatal error: {type(exc).__name__}: {exc}")
        raise