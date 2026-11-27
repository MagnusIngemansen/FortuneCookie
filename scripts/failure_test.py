"""Slet den valgte lederpod og mål den synlige afbrydelse ved service-URL'en."""

import argparse
import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import time

import aiohttp
from load_test import sample, save_results


def kubectl(args, *command, check=True):
    result = subprocess.run(
        [args.kubectl, "-n", args.namespace, *command],
        capture_output=True, text=True, encoding="utf-8", timeout=30,
    )
    if check and result.returncode:
        raise RuntimeError(result.stderr)
    return result.stdout if check else result.stdout + result.stderr


async def run(args):
    folder = Path(args.out)
    folder.mkdir(parents=True, exist_ok=True)
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=1)) as session:
        first = await sample(session, args.url)
        if first["status"] != 200 or first["error"]:
            raise RuntimeError("Der skal være en fungerende leder før forsøget")
        old_leader = first["leader"]
        # Undgå at slette en pod fra et andet projekt eller en anden namespace.
        pod = json.loads(await asyncio.to_thread(kubectl, args, "get", "pod", old_leader, "-o", "json"))
        if pod["metadata"].get("labels", {}).get("app") != "fortune":
            raise RuntimeError("Lederpod har ikke projektets label app=fortune")
        before = await asyncio.to_thread(kubectl, args, "logs", old_leader, "--timestamps=true")
        (folder / "old-leader.log").write_text(before, encoding="utf-8")
        rows = []
        start = time.perf_counter()
        delete_started = None
        delete_finished_ms = None
        delete_task = None
        while time.perf_counter() - start < args.seconds:
            elapsed = time.perf_counter() - start
            if elapsed >= 3 and delete_task is None:
                delete_started = time.perf_counter()
                print(f"Sletter lederpod: {old_leader}")
                # Almindelig sletning stopper processen; --wait=false ændrer ikke grace period.
                delete_task = asyncio.create_task(asyncio.to_thread(
                    kubectl, args, "delete", "pod", old_leader, "--wait=false",
                ))
            if delete_task and delete_task.done() and delete_finished_ms is None:
                (folder / "delete.txt").write_text(delete_task.result(), encoding="utf-8")
                delete_finished_ms = round((time.perf_counter() - delete_started) * 1000, 3)
            row = {"start_ms": round(elapsed * 1000, 3)}
            row.update(await sample(session, args.url))
            row["end_ms"] = round((time.perf_counter() - start) * 1000, 3)
            rows.append(row)
            await asyncio.sleep(0.1)
        # Afvent også delete-fejl, hvis sidste måling faldt sammen med kommandoen.
        deletion_output = await delete_task
        (folder / "delete.txt").write_text(deletion_output, encoding="utf-8")
    deletion_ms = (delete_started - start) * 1000
    good = [r for r in rows if r["status"] == 200 and not r["error"]]
    new = [r for r in good if r["start_ms"] >= deletion_ms and r["leader"] != old_leader]
    gaps = [b["end_ms"] - a["end_ms"] for a, b in zip(good, good[1:])]
    logs = await asyncio.to_thread(
        kubectl, args, "logs", "-l", "app=fortune", "--prefix=true", "--timestamps=true", "--tail=-1",
        check=False,
    )
    (folder / "surviving-pods.log").write_text(logs, encoding="utf-8")
    summary = {
        "utc": datetime.now(timezone.utc).isoformat(), "url": args.url,
        "namespace": args.namespace, "old_leader": old_leader,
        "delete_started_ms": round(deletion_ms, 3), "delete_command_ms": delete_finished_ms,
        "first_new_leader": new[0]["leader"] if new else None,
        "first_new_cookie_after_delete_ms": round(new[0]["end_ms"] - deletion_ms, 3) if new else None,
        "failed_requests_after_delete": sum(
            r["status"] != 200 or bool(r["error"]) for r in rows if r["start_ms"] >= deletion_ms
        ),
        "largest_success_gap_ms": round(max(gaps), 3) if gaps else None,
        "max_response_ms": max(r["ms"] for r in rows),
        "note": "Klientmåling inkl. pod-stop, routing og ledervalg. Se logs for selve valgforløbet.",
    }
    save_results(folder, "failure", rows, summary)
    if not new:
        raise RuntimeError("Ingen ny leder observeret; se de gemte målinger og logs")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--namespace", default="fortune-demo")
    parser.add_argument("--kubectl", default="kubectl")
    parser.add_argument("--seconds", type=float, default=20)
    parser.add_argument("--out", default="results/failure")
    args = parser.parse_args()
    if args.seconds < 10:
        parser.error("Mål i mindst 10 sekunder")
    asyncio.run(run(args))
