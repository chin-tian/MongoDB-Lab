"""Generate synthetic order workloads offline using Python 3.12+.

No database client, network activity or environment credentials. Output paths must
be new directories. In MongoDB, map created_at_ms to BSON Date field created_at.
Example: python scripts/generate_orders.py --out data/generated/orders
"""
from __future__ import annotations

import argparse
import hashlib
import json
import platform
import random
from collections import Counter
from pathlib import Path

BASE_MS = 1735689600000  # 2025-01-01T00:00:00Z
MIX = {"PAID": 50, "SHIPPED": 25, "CANCELLED": 20, "REFUNDED": 5}
TOP_K = 20
VERSION = 1


def line(obj: dict) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n"


def digest(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def orders_for_user(uid: int, count: int, seed: int) -> list[dict]:
    """Keep total orders per user equal. Make ties without correlating time and ID."""
    rng = random.Random(f"orders/{seed}/{uid}")
    statuses = [s for s, n in MIX.items() for _ in range(n)] * (count // 100)
    rng.shuffle(statuses)
    # Assign four orders per timestamp before enforcing the Top-20 tie.
    times = [BASE_MS + (i // 4) * 60_000 for i in range(count)]
    rng.shuffle(times)
    rows = []
    for i, (status, time_ms) in enumerate(zip(statuses, times)):
        rows.append({"_id": (uid - 1) * count + i + 1, "user_id": uid,
                     "status": status, "created_at_ms": time_ms,
                     "amount_cents": rng.randint(100, 250_000)})
    # Force a tie between ranks 20 and 21 for every user, independent of request skew.
    paid = sorted((r for r in rows if r["status"] == "PAID"),
                  key=lambda r: r["created_at_ms"], reverse=True)
    paid[TOP_K]["created_at_ms"] = paid[TOP_K - 1]["created_at_ms"]
    return rows


def expected(rows: list[dict], uid: int, status: str) -> dict:
    selected = [r for r in rows if r["status"] == status]
    selected.sort(key=lambda r: (r["created_at_ms"], r["_id"]), reverse=True)
    return {"user_id": uid, "status": status, "matched": len(selected),
            "ids": [r["_id"] for r in selected[:TOP_K]],
            "tie_at_cutoff": len(selected) > TOP_K and
            selected[TOP_K - 1]["created_at_ms"] == selected[TOP_K]["created_at_ms"]}


def make_requests(folder: Path, users: int, requests: int, hot_n: int, seed: int) -> dict:
    """Balanced per-user counts for uniform. Exactly 80% from the hot set for hot."""
    all_users = list(range(1, users + 1))
    random.Random(f"set/{seed}").shuffle(all_users)
    hot, cold = all_users[:hot_n], all_users[hot_n:]
    hot_set = set(hot)
    with (folder / "hot_users.json").open("x", encoding="ascii", newline="\n") as out:
        out.write(json.dumps(sorted(hot)) + "\n")
    summary = {}
    for kind in ("uniform", "hot"):
        rng = random.Random(f"{kind}/{seed}")
        if kind == "uniform":
            targets = (all_users * ((requests + users - 1) // users))[:requests]
        else:
            k = 4 * requests // 5
            targets = [rng.choice(hot) for _ in range(k)]
            targets.extend(rng.choice(cold) for _ in range(requests - k))
        rng.shuffle(targets)
        with (folder / f"{kind}.jsonl").open("x", encoding="ascii", newline="\n") as out:
            for i, uid in enumerate(targets, 1):
                out.write(line({"request_id": i, "user_id": uid, "status": "PAID"}))
        freq = Counter(targets)
        summary[kind] = {"requests": len(targets), "distinct_users": len(freq),
                         "hot_set_hits": sum(freq[u] for u in hot),
                         "max_requests_per_user": max(freq.values())}
    return summary


def generate(args: argparse.Namespace) -> dict:
    folder = args.out
    folder.mkdir(parents=True, exist_ok=False)
    matched = {}
    n = 0
    with (folder / "orders.jsonl").open("x", encoding="ascii", newline="\n") as orders, \
         (folder / "expected.jsonl").open("x", encoding="ascii", newline="\n") as answers:
        miss = expected([], args.users + 1, "PAID")
        answers.write(line(miss))
        matched["missing_user"] = miss["matched"]
        for uid in range(1, args.users + 1):
            rows = orders_for_user(uid, args.orders_per_user, args.seed)
            for row in rows:
                orders.write(line(row))
                n += 1
            for status in MIX:
                answer = expected(rows, uid, status)
                if uid == 1:
                    matched[status] = answer["matched"]
                if status == "PAID" and not answer["tie_at_cutoff"]:
                    raise RuntimeError("Top-20 tie condition failed")
                answers.write(line(answer))
    summary = make_requests(folder, args.users, args.requests, args.hot_users, args.seed)
    files = ["orders.jsonl", "expected.jsonl", "hot_users.json", "uniform.jsonl", "hot.jsonl"]
    manifest = {
        "version": VERSION, "python": platform.python_version(), "seed": args.seed,
        "users": args.users, "orders_per_user": args.orders_per_user, "orders": n,
        "hot_users": args.hot_users, "requests_per_workload": args.requests,
        "workloads": summary, "user_1_and_miss_match_counts": matched,
        "sort": [["created_at", -1], ["_id", -1]], "limit": TOP_K,
        "time_mapping": "created_at_ms -> created_at (UTC BSON Date)",
        "sha256": {name: digest(folder / name) for name in files},
    }
    # A manifest is written last. Never treat a partial output as a valid batch.
    with (folder / "manifest.json").open("x", encoding="ascii", newline="\n") as out:
        out.write(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return manifest


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", required=True, type=Path, help="New batch directory")
    p.add_argument("--users", type=int, default=100)
    p.add_argument("--orders-per-user", type=int, default=100)
    p.add_argument("--requests", type=int, default=1000, help="Per workload, multiple of 5")
    p.add_argument("--hot-users", type=int, help="Default: floor(10%% of users), minimum 1")
    p.add_argument("--seed", type=int, default=20261226)
    a = p.parse_args()
    if not 2 <= a.users <= 10_000:
        p.error("--users must be in [2, 10000]")
    if not 100 <= a.orders_per_user <= 10_000 or a.orders_per_user % 100:
        p.error("--orders-per-user must be a multiple of 100 in [100, 10000]")
    if a.users * a.orders_per_user > 1_000_000:
        p.error("The offline generator allows at most 1000000 orders per batch")
    if not 5 <= a.requests <= 200_000 or a.requests % 5:
        p.error("--requests must be a multiple of 5 in [5, 200000]")
    if a.hot_users is None:
        a.hot_users = max(1, a.users // 10)
    if not 1 <= a.hot_users < a.users:
        p.error("--hot-users must be in [1, users-1]")
    try:
        manifest = generate(a)
    except FileExistsError:
        p.error("Output already exists. Choose a new --out directory. Nothing overwritten.")
    except OSError as exc:
        p.error(f"File operation failed ({exc.strerror}). Discard incomplete batches.")
    print(json.dumps(manifest, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
