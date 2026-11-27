"""Belast web-servicen og gem svartider. Kør fra projektmappen."""

import argparse
import asyncio
import csv
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import statistics
import time

import aiohttp


def save_results(folder, name, rows, summary):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / f"{name}.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    (folder / f"{name}.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8",
    )
    print(json.dumps(summary, indent=2, ensure_ascii=False))


async def sample(session, url):
    started = time.perf_counter()
    status, leader, error = 0, "", ""
    try:
        async with session.get(url.rstrip("/") + "/fortune") as response:
            status = response.status
            if status == 200:
                data = await response.json()
                if not data.get("fortune"):
                    raise ValueError("Tom cookie")
                leader = data["leader"]["name"]
            else:
                error = await response.text()
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError, KeyError) as exc:
        error = str(exc) or type(exc).__name__
    return {"status": status, "ms": round((time.perf_counter() - started) * 1000, 3),
            "leader": leader, "error": error}


async def run(args):
    semaphore = asyncio.Semaphore(args.concurrency)
    rows = []
    start = time.perf_counter()
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as session:
        async def request(number):
            async with semaphore:
                row = {"request": number, "start_ms": round((time.perf_counter() - start) * 1000, 3)}
                row.update(await sample(session, args.url))
                rows.append(row)
        await asyncio.gather(*(request(i + 1) for i in range(args.requests)))
    elapsed = time.perf_counter() - start
    good = sorted(row["ms"] for row in rows if row["status"] == 200 and not row["error"])
    summary = {
        "utc": datetime.now(timezone.utc).isoformat(), "url": args.url,
        "requests": args.requests, "concurrency": args.concurrency,
        "successful": len(good), "failed": len(rows) - len(good),
        "elapsed_s": round(elapsed, 3), "successful_per_second": round(len(good) / elapsed, 2),
        "successful_mean_ms": round(statistics.mean(good), 3) if good else None,
        "successful_median_ms": statistics.median(good) if good else None,
        "successful_p95_ms": good[math.ceil(len(good) * 0.95) - 1] if good else None,
        "successful_max_ms": max(good) if good else None,
    }
    save_results(args.out, "load", sorted(rows, key=lambda row: row["request"]), summary)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True, help="Service-URL uden /fortune")
    parser.add_argument("--requests", type=int, default=500)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--out", default="results/load")
    args = parser.parse_args()
    if args.requests < 1 or args.concurrency < 1:
        parser.error("requests og concurrency skal være positive")
    asyncio.run(run(args))
