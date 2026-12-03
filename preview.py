#!/usr/bin/env python3
"""
Preview: run the full filter chain on the USDC transfers downloaded SO FAR, without touching
the main pipeline's database (it only reads pull.db and works in a separate preview folder).

  python preview.py --db /data/pull.db --out /data/preview --rpc URL --hypersync URL [--max-senders 20000]

Result: <out>/candidates.csv, <out>/funnel.csv, <out>/preview_meta.json.
This is a partial, early look: it covers only the blocks downloaded so far, and if there are
more senders than --max-senders it checks a random sample of them (stated in preview_meta.json).
"""
import argparse, json, os, random, sqlite3, sys, time
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import hypersync_pull as hp  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--rpc", default="https://mainnet.base.org")
    ap.add_argument("--hypersync", default="https://base.hypersync.xyz")
    ap.add_argument("--max-senders", type=int, default=20000)
    ap.add_argument("--start", default="")
    ap.add_argument("--end", default="")
    ap.add_argument("--wallets-only", action="store_true",
                    help="only classify wallet types (RPC only, no HyperSync); skips 4337-receiver/history/export")
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()

    os.makedirs(a.out, exist_ok=True)
    os.chdir(a.out)
    for fn in ("pull.db", "pull.db-wal", "pull.db-shm", "candidates.csv", "funnel.csv", "preview_meta.json",
               "smart_wallets.csv"):
        if os.path.exists(fn):
            os.remove(fn)

    t0 = time.time()
    src = sqlite3.connect(a.db, timeout=30)
    meta = dict(src.execute("SELECT k, v FROM meta").fetchall())
    rows = src.execute("SELECT blk, li, ts, tx, frm, too, amt FROM transfers").fetchall()
    src.close()
    print(f"Snapshot: {len(rows):,} stored $1-$50k transfers "
          f"(of {int(meta.get('n_all', 0)):,} USDC transfers seen so far).", flush=True)
    if not rows:
        print("No data yet.", flush=True)
        return

    # infrastructure: >= 200 distinct counterparties within the snapshot
    cps = defaultdict(set)
    for r in rows:
        cps[r[4]].add(r[5]); cps[r[5]].add(r[4])
    infra = {x for x, s in cps.items() if len(s) >= hp.INFRA_COUNTERPARTIES}
    del cps
    keep = [r for r in rows if r[4] not in infra and r[5] not in infra]
    senders = sorted({r[4] for r in keep})
    sampled = len(senders) > a.max_senders
    if sampled:
        random.seed(a.seed)
        senders = sorted(random.sample(senders, a.max_senders))
    sset = set(senders)
    keep = [r for r in keep if r[4] in sset]
    print(f"Infrastructure wallets: {len(infra):,}. Senders checked: {len(senders):,}"
          f"{' (random sample)' if sampled else ''}.", flush=True)

    hp.DB = "pull.db"
    c = hp.db()
    c.executemany("INSERT OR IGNORE INTO transfers VALUES(?,?,?,?,?,?,?)", keep)
    c.execute("CREATE TABLE IF NOT EXISTS infra(addr BLOB)")
    c.executemany("INSERT INTO infra VALUES(?)", [(x,) for x in infra])
    for k in ("n_all", "v_all", "n_nodust", "v_nodust"):
        if k in meta:
            hp.meta_set(c, k, meta[k])
    c.commit()

    rpc = hp.RPC(a.rpc)
    hs = hp.HyperSync(a.hypersync, hp.load_token())
    print("Classifying senders (eth_getCode / Safe owners)...", flush=True)
    hp.classify_code(rpc, c, senders)
    k0 = dict(c.execute("SELECT kind, COUNT(*) FROM wallets GROUP BY kind").fetchall())
    print(f"Sender wallet types (before 4337 check): {k0}", flush=True)
    if a.wallets_only:
        import csv as _csv
        ok_ = "('7702','Safe','4337')"
        with open("smart_wallets.csv", "w", newline="") as f:
            w = _csv.writer(f)
            w.writerow(["address", "account_type", "detail", "role"])
            for addr, kind, detail in c.execute(
                    f"SELECT addr, kind, detail FROM wallets WHERE kind IN {ok_} ORDER BY kind"):
                w.writerow([hp.b2h(addr), kind, detail, "sender"])
        with open("preview_meta.json", "w") as f:
            json.dump({"mode": "wallets-only (no USDC-only check, no matching)",
                       "senders_checked": len(senders), "senders_random_sample": sampled, "seed": a.seed,
                       "wallet_types_found": k0, "minutes": round((time.time() - t0) / 60, 1)}, f, indent=2)
        print("Wrote smart_wallets.csv (wallets-only). Preview finished.", flush=True)
        return
    print("4337 check for sender contracts...", flush=True)
    hp.mark_4337(hs, c)
    ok = "('7702','Safe','4337')"
    receivers = [r[0] for r in c.execute(
        f"SELECT DISTINCT too FROM transfers WHERE frm IN (SELECT addr FROM wallets WHERE kind IN {ok})")]
    print(f"Classifying {len(receivers):,} receivers of smart-wallet senders...", flush=True)
    hp.classify_code(rpc, c, receivers)
    hp.mark_4337(hs, c)
    kinds = dict(c.execute("SELECT kind, COUNT(*) FROM wallets GROUP BY kind").fetchall())
    print(f"Wallet types: {kinds}", flush=True)

    import csv as _csv
    with open("smart_wallets.csv", "w", newline="") as f:
        w = _csv.writer(f)
        w.writerow(["address", "account_type", "detail", "role"])
        snd = set(senders)
        for addr, kind, detail in c.execute(
                f"SELECT addr, kind, detail FROM wallets WHERE kind IN {ok} ORDER BY kind"):
            w.writerow([hp.b2h(addr), kind, detail, "sender" if addr in snd else "receiver"])
    print("Wrote smart_wallets.csv", flush=True)
    print("Full-history token check (USDC-only)...", flush=True)
    hp.phase_history(None, hs, rpc, c)

    class A:  # export arguments
        start = a.start or "?"
        end = a.end or "?"
    hp.phase_export(A, hs, rpc, c)

    with open("preview_meta.json", "w") as f:
        json.dump({
            "covers": "only the blocks downloaded so far by the main run",
            "transfers_seen_so_far": int(meta.get("n_all", 0)),
            "stored_1_to_50k_transfers": len(rows),
            "infrastructure_wallets_excluded": len(infra),
            "senders_checked": len(senders),
            "senders_random_sample": sampled,
            "wallet_types_found": kinds,
            "minutes": round((time.time() - t0) / 60, 1),
        }, f, indent=2)
    print("Preview finished.", flush=True)


if __name__ == "__main__":
    main()
