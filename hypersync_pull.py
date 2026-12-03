#!/usr/bin/env python3
"""
Base native-USDC remittance-pattern pull: Envio HyperSync (free tier) + a Base RPC.
Public on-chain data. Run this on your own computer.

Setup (once):
    pip install requests openpyxl
    Put your token in a file named .env next to this script:   HYPERSYNC_TOKEN=xxxxxxxx

Run the phases in order. Every phase is resumable: if it stops, run it again.
    python hypersync_pull.py probe            # ~1 min: measures volume, estimates time/disk. Run first.
    python hypersync_pull.py usdc             # all USDC transfers in the window -> pull.db
    python hypersync_pull.py classify         # 7702 / Safe 1-of-1 / 4337 checks on candidate wallets
    python hypersync_pull.py history          # full-history token check (USDC-only) for surviving wallets
    python hypersync_pull.py export           # -> candidates.csv + funnel.csv
    python build_sheet.py candidates.csv --funnel funnel.csv --rpc https://mainnet.base.org

Options: --start 2026-01-01 --end 2026-12-01 (end exclusive), --rpc URL, --hypersync URL.
Nothing here targets a total: the sheet reports whatever the filters produce.
"""
import argparse, csv, json, os, sqlite3, statistics, sys, time
from collections import defaultdict
from datetime import datetime, timezone

import requests

USDC = "0x833589fcd6edb6e08f4c7c32d4f71b54bda02913"
TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
USEROP_EVENT = "0x49628fd1471006c1482da88028e9ce4dbb080b815c9b0344d39e5a8e6ec1419f"
ENTRYPOINTS = ["0x5ff137d4b0fdcd49dca30c7cf57e578a026d2789",   # v0.6
               "0x0000000071727de22e5e9d8baf0edac6f37da032"]   # v0.7
MASTERCOPY_SEL = "a619486e"
SEL_GET_OWNERS, SEL_GET_THRESHOLD = "0xa0e67e2b", "0xe75235b8"
SEL_ENTRYPOINT = "0xb0d691fe"   # entryPoint()
INFRA_COUNTERPARTIES = 200
DB = "pull.db"


# ---------------------------------------------------------------- helpers
def load_token():
    tok = os.environ.get("HYPERSYNC_TOKEN")
    if not tok and os.path.exists(".env"):
        for line in open(".env"):
            if line.strip().startswith("HYPERSYNC_TOKEN="):
                tok = line.split("=", 1)[1].strip().strip('"').strip("'")
    if not tok:
        sys.exit("No HYPERSYNC_TOKEN found (env var or .env file).")
    return tok


def pad(addr):
    return "0x" + "0" * 24 + addr.lower()[2:]


def unpad(topic):
    return "0x" + topic[-40:].lower()


def h2b(x):
    return bytes.fromhex(x[2:])


def b2h(b):
    return "0x" + b.hex()


class HyperSync:
    def __init__(self, url, token):
        self.url = url.rstrip("/") + "/query"
        self.s = requests.Session()
        self.s.headers.update({"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
        self.bytes = 0

    def query(self, body, attempts=12):
        last = None
        for attempt in range(attempts):
            try:
                r = self.s.post(self.url, data=json.dumps(body), timeout=180)
            except requests.RequestException as e:
                last = type(e).__name__
                time.sleep(min(120, 2 ** attempt)); continue
            if r.status_code == 401:
                sys.exit("HyperSync rejected the token (401). Check HYPERSYNC_TOKEN.")
            if r.status_code in (408, 429, 500, 502, 503, 504):
                last = f"HTTP {r.status_code}"
                time.sleep(min(120, 2 ** attempt)); continue
            r.raise_for_status()
            self.bytes += len(r.content)
            return r.json()
        raise RuntimeError(f"HyperSync kept failing ({last}); try again later (free-tier rate limit?).")

    def height(self):
        for attempt in range(8):
            try:
                r = self.s.get(self.url[:-len("/query")] + "/height", timeout=60)
                if r.ok:
                    return r.json()["height"]
            except requests.RequestException:
                pass
            time.sleep(min(60, 2 ** attempt))
        raise RuntimeError("Could not read HyperSync height.")

    def stream(self, body, from_block, to_block):
        """Yields (logs, block_ts_map, next_block)."""
        cur = from_block
        while cur < to_block:
            b = dict(body, from_block=cur, to_block=to_block)
            res = self.query(b)
            data = res.get("data", [])
            chunks = data if isinstance(data, list) else [data]
            logs, ts = [], {}
            for c in chunks:
                logs.extend(c.get("logs") or [])
                for blk in c.get("blocks") or []:
                    ts[blk["number"]] = int(blk["timestamp"], 16) if isinstance(blk["timestamp"], str) else blk["timestamp"]
            nxt = res.get("next_block", to_block)
            yield logs, ts, nxt
            if nxt <= cur:
                break
            cur = nxt


class RPC:
    def __init__(self, url):
        self.url, self.s = url, requests.Session()

    def batch(self, calls):
        body = [{"jsonrpc": "2.0", "id": i, "method": m, "params": p} for i, (m, p) in enumerate(calls)]
        for attempt in range(8):
            try:
                r = self.s.post(self.url, json=body, timeout=60)
                if r.status_code == 429:
                    time.sleep(min(60, 2 ** attempt)); continue
                r.raise_for_status()
                out = r.json()
                if isinstance(out, dict):  # some providers answer a whole batch with one error
                    time.sleep(min(60, 2 ** attempt)); continue
                res = {o["id"]: o.get("result") for o in out}
                return [res.get(i) for i in range(len(calls))]
            except (requests.RequestException, ValueError):
                time.sleep(min(60, 2 ** attempt))
        raise RuntimeError("RPC kept failing; try another --rpc URL.")

    def one(self, m, p):
        return self.batch([(m, p)])[0]

    def block_at(self, ts):
        """First block with timestamp >= ts (binary search)."""
        hi = int(self.one("eth_blockNumber", []), 16)
        lo = 0
        while lo < hi:
            mid = (lo + hi) // 2
            t = int(self.one("eth_getBlockByNumber", [hex(mid), False])["timestamp"], 16)
            if t < ts:
                lo = mid + 1
            else:
                hi = mid
        return lo


def ts_of(date):
    return int(datetime.strptime(date, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())


def db():
    c = sqlite3.connect(DB)
    c.executescript("""
    PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
    CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
    CREATE TABLE IF NOT EXISTS transfers(blk INTEGER, li INTEGER, ts INTEGER, tx BLOB,
        frm BLOB, too BLOB, amt REAL, PRIMARY KEY(blk, li)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS wallets(addr BLOB PRIMARY KEY, kind TEXT, detail TEXT, has_uo INTEGER);
    CREATE TABLE IF NOT EXISTS tokens(addr BLOB PRIMARY KEY, other_sent INTEGER, other_recv INTEGER, nft INTEGER);
    """)
    return c


def meta_get(c, k, default=None):
    r = c.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
    return r[0] if r else default


def meta_set(c, k, v):
    c.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", (k, str(v)))


def window_blocks(c, rpc, start, end):
    key = f"window:{start}:{end}"
    if meta_get(c, key):
        a, b = meta_get(c, key).split(",")
        return int(a), int(b)
    print("Finding block range for the window...", file=sys.stderr)
    a, b = rpc.block_at(ts_of(start)), rpc.block_at(ts_of(end))
    meta_set(c, key, f"{a},{b}"); c.commit()
    return a, b


USDC_BODY = {
    "logs": [{"address": [USDC], "topics": [[TRANSFER]]}],
    "field_selection": {"log": ["block_number", "log_index", "topic1", "topic2", "data"],
                        "block": ["number", "timestamp"]},
}


# ---------------------------------------------------------------- phases
def phase_probe(a, hs, rpc, c):
    start, end = window_blocks(c, rpc, a.start, a.end)
    days = (ts_of(a.end) - ts_of(a.start)) / 86400
    per_day = (end - start) / days
    samples = [start + int((end - start) * f) for f in (0.02, 0.25, 0.5, 0.75, 0.97)]
    counts, secs, byts = [], 0.0, 0
    for s in samples:
        e = s + int(per_day / 24)  # one hour per sample
        n, t0, b0 = 0, time.time(), hs.bytes
        for logs, _, _ in hs.stream(USDC_BODY, s, e):
            n += len(logs)
        secs += time.time() - t0; byts += hs.bytes - b0
        counts.append(n * 24)
        print(f"  sample at block {s}: ~{n * 24:,} USDC transfers/day", file=sys.stderr)
    avg = statistics.mean(counts)
    total = avg * days
    k = len(samples)
    hours = secs / k * 24 * days / 3600
    print(f"\nWindow {a.start} -> {a.end} (blocks {start}-{end}, {days:.0f} days)")
    print(f"Estimated USDC transfers: {total:,.0f}  (~{avg:,.0f}/day)")
    print(f"Estimated download: {byts / k * 24 * days / 1e9:,.1f} GB, time at this rate: {hours:,.1f} h")
    print(f"Estimated pull.db size: up to {total * 75 / 1e9:,.1f} GB (less: only $1-$50k rows are stored)")
    print(f"Per 30 days: ~{byts / k * 24 * 30 / 1e9:,.1f} GB download, ~{secs / k * 24 * 30 / 3600:,.1f} h")
    print("If that is too much, run the next phases on a shorter window with --start/--end and say so in the results.")


def _usdc_worker(args):
    """Runs in a child process: pulls one block segment and sends parsed pages to the parent."""
    seg, frm_blk, to_blk, url, token, q = args
    hs = HyperSync(url, token)
    for logs, ts, nxt in hs.stream(USDC_BODY, frm_blk, to_blk):
        rows, n_all, v_all, n_nd, v_nd = [], 0, 0.0, 0, 0.0
        for lg in logs:
            if not lg.get("topic1") or not lg.get("topic2"):
                continue
            amt = int(lg["data"], 16) / 1e6
            n_all += 1; v_all += amt
            f, t = lg["topic1"][-40:], lg["topic2"][-40:]
            if amt < 0.25 or f == t or int(f, 16) == 0 or int(t, 16) == 0:
                continue
            n_nd += 1; v_nd += amt
            if amt < 1 or amt > 50000:
                continue
            rows.append((lg["block_number"], lg["log_index"], ts.get(lg["block_number"], 0),
                         None, bytes.fromhex(f), bytes.fromhex(t), amt))
        q.put((seg, min(nxt, to_blk), rows, n_all, v_all, n_nd, v_nd))
    q.put((seg, None, None, 0, 0, 0, 0))


def phase_usdc(a, hs, rpc, c):
    import multiprocessing as mp
    start, end = window_blocks(c, rpc, a.start, a.end)
    workers = max(1, int(os.environ.get("USDC_WORKERS", a.workers)))
    plan = meta_get(c, "usdc_plan")
    if plan:
        segs = json.loads(plan)                     # [[seg_start, seg_end], ...]
    else:
        first = int(meta_get(c, "usdc_next", start))  # resume an older single-cursor run
        step = max(1, (end - first) // workers)
        bounds = [first + k * step for k in range(workers)] + [end]
        segs = [[bounds[k], bounds[k + 1]] for k in range(workers)]
        if first > start:
            segs.insert(0, [start, first])           # already done
            meta_set(c, "usdc_seg0_next", first)
        meta_set(c, "usdc_plan", json.dumps(segs)); c.commit()
    nxt = {k: int(meta_get(c, f"usdc_seg{k}_next", s0)) for k, (s0, e0) in enumerate(segs)}
    todo = [(k, nxt[k], e0) for k, (s0, e0) in enumerate(segs) if nxt[k] < e0]
    n_all = int(meta_get(c, "n_all", 0)); v_all = float(meta_get(c, "v_all", 0))
    n_nd = int(meta_get(c, "n_nodust", 0)); v_nd = float(meta_get(c, "v_nodust", 0))
    total = end - start
    done_blocks = lambda: sum(min(nxt[k], e0) - s0 for k, (s0, e0) in enumerate(segs))
    print(f"USDC pull: {len(todo)} segment(s) left, {workers} parallel worker(s).", file=sys.stderr)
    if todo:
        token = load_token()
        m = mp.Manager(); q = m.Queue(maxsize=64)
        pool = mp.Pool(len(todo))
        res = pool.map_async(_usdc_worker, [(k, f0, e0, a.hypersync, token, q) for k, f0, e0 in todo])
        live, t0, d0 = len(todo), time.time(), done_blocks()
        while live:
            seg, n, rows, na, va, nn, vn = q.get()
            if n is None:
                live -= 1; continue
            c.executemany("INSERT OR IGNORE INTO transfers VALUES(?,?,?,?,?,?,?)", rows)
            nxt[seg] = n
            n_all += na; v_all += va; n_nd += nn; v_nd += vn
            meta_set(c, f"usdc_seg{seg}_next", n)
            meta_set(c, "n_all", n_all); meta_set(c, "v_all", v_all)
            meta_set(c, "n_nodust", n_nd); meta_set(c, "v_nodust", v_nd)
            meta_set(c, "usdc_next", start + done_blocks())   # overall progress for /status
            c.commit()
            d = done_blocks()
            rate = (d - d0) / max(1e-9, time.time() - t0)
            eta = (total - d) / max(1e-9, rate) / 3600
            print(f"\r  {d / max(1, total) * 100:5.1f}%  rows so far {n_all:,}  ETA {eta:,.1f} h   ", end="", file=sys.stderr)
        res.get(); pool.close(); pool.join()
    meta_set(c, "usdc_next", end); c.commit()
    print("\nUSDC pull complete.", file=sys.stderr)


def classify_code(rpc, c, addrs, batch=100):
    """eth_getCode (+ Safe owners/threshold) for addresses not yet in wallets."""
    todo = [x for x in addrs if not c.execute("SELECT 1 FROM wallets WHERE addr=?", (x,)).fetchone()]
    for i in range(0, len(todo), batch):
        chunk = todo[i:i + batch]
        codes = rpc.batch([("eth_getCode", [b2h(x), "latest"]) for x in chunk])
        safes = [x for x, code in zip(chunk, codes) if code and MASTERCOPY_SEL in code.lower()
                 and not code.lower().startswith("0xef0100")]
        sinfo = {}
        if safes:
            res = rpc.batch([q for x in safes for q in (
                ("eth_call", [{"to": b2h(x), "data": SEL_GET_OWNERS}, "latest"]),
                ("eth_call", [{"to": b2h(x), "data": SEL_GET_THRESHOLD}, "latest"]))])
            for j, x in enumerate(safes):
                try:
                    sinfo[x] = (int(res[2 * j][66:130], 16), int(res[2 * j + 1], 16))
                except Exception:
                    sinfo[x] = (None, None)
        rows = []
        for x, code in zip(chunk, codes):
            code = (code or "0x").lower()
            if code == "0x":
                rows.append((x, "EOA", "", None))
            elif code.startswith("0xef0100"):
                rows.append((x, "7702", "delegate=0x" + code[8:48], None))
            elif x in sinfo:
                o, t = sinfo[x]
                rows.append((x, "Safe" if (o == 1 and t == 1) else "Safe-multisig", f"owners={o};threshold={t}", None))
            else:
                rows.append((x, "other_contract", "", None))
        # fast ERC-4337 test: smart accounts expose entryPoint(); v0.6 / v0.7 EntryPoint => 4337
        others = [r[0] for r in rows if r[1] == "other_contract"]
        if others:
            eps = rpc.batch([("eth_call", [{"to": b2h(x), "data": SEL_ENTRYPOINT}, "latest"]) for x in others])
            epmap = {}
            for x, res in zip(others, eps):
                if res and len(res) >= 66:
                    ep = "0x" + res[-40:].lower()
                    if ep in ENTRYPOINTS:
                        epmap[x] = ep
            rows = [(r[0], "4337", f"entryPoint={epmap[r[0]]}", 2) if r[0] in epmap else r for r in rows]
        c.executemany("INSERT OR REPLACE INTO wallets VALUES(?,?,?,?)", rows)
        c.commit()
        print(f"\r  getCode {min(i + batch, len(todo)):,}/{len(todo):,}", end="", file=sys.stderr)
    print(file=sys.stderr)


def mark_4337(hs, c, chunk_size=250):
    """other_contract wallets with UserOperationEvent activity (EntryPoint v0.6/v0.7) -> 4337.
    Batches that HyperSync keeps rejecting are split in half; a single wallet that still cannot be
    checked is left as 'other_contract' with has_uo = -1 (unknown) and counted in the log."""
    if os.environ.get("FULL_4337_SCAN", "0") != "1":
        return   # default: 4337 decided by entryPoint() in classify_code (fast); set FULL_4337_SCAN=1 for the slow scan
    todo = [r[0] for r in c.execute("SELECT addr FROM wallets WHERE kind='other_contract' AND has_uo IS NULL")]
    if not todo:
        return
    tip = hs.height()
    unknown = 0

    def check(chunk):
        nonlocal unknown
        body = {"logs": [{"address": ENTRYPOINTS, "topics": [[USEROP_EVENT], [], [pad(b2h(x)) for x in chunk]]}],
                "field_selection": {"log": ["topic2"]}}
        found = set()
        try:
            for logs, _, _ in hs.stream(body, 0, tip + 1):
                found.update(unpad(lg["topic2"]) for lg in logs if lg.get("topic2"))
        except RuntimeError as e:
            if len(chunk) > 1:
                print(f"\n  4337 batch of {len(chunk)} failed ({e}); splitting", file=sys.stderr)
                h = len(chunk) // 2
                check(chunk[:h]); check(chunk[h:])
                return
            unknown += 1
            c.execute("UPDATE wallets SET has_uo=-1 WHERE addr=?", (chunk[0],)); c.commit()
            return
        c.executemany("UPDATE wallets SET kind='4337', has_uo=1 WHERE addr=?", [(h2b(a),) for a in found])
        c.executemany("UPDATE wallets SET has_uo=0 WHERE addr=? AND has_uo IS NULL", [(x,) for x in chunk])
        c.commit()

    for i in range(0, len(todo), chunk_size):
        check(todo[i:i + chunk_size])
        n4337 = c.execute("SELECT COUNT(*) FROM wallets WHERE kind='4337'").fetchone()[0]
        print(f"\r  4337 check {min(i + chunk_size, len(todo)):,}/{len(todo):,}  (4337 found so far: {n4337:,})",
              end="", file=sys.stderr)
    print(file=sys.stderr)
    if unknown:
        print(f"  {unknown:,} contract wallet(s) could not be checked for 4337 (left out).", file=sys.stderr)


def phase_classify(a, hs, rpc, c):
    print("Indexing and finding infrastructure wallets...", file=sys.stderr)
    c.executescript(f"""
    CREATE INDEX IF NOT EXISTS t_frm ON transfers(frm);
    CREATE INDEX IF NOT EXISTS t_too ON transfers(too);
    DROP TABLE IF EXISTS infra;
    CREATE TABLE infra AS
      SELECT a AS addr FROM (
        SELECT frm AS a, too AS b FROM transfers UNION SELECT too, frm FROM transfers)
      GROUP BY a HAVING COUNT(*) >= {INFRA_COUNTERPARTIES};
    CREATE INDEX IF NOT EXISTS infra_a ON infra(addr);
    """)
    inband = "frm NOT IN (SELECT addr FROM infra) AND too NOT IN (SELECT addr FROM infra)"
    senders = [r[0] for r in c.execute(f"SELECT DISTINCT frm FROM transfers WHERE {inband}")]
    print(f"Classifying {len(senders):,} senders...", file=sys.stderr)
    classify_code(rpc, c, senders)
    mark_4337(hs, c)
    ok = "('7702','Safe','4337')"
    receivers = [r[0] for r in c.execute(
        f"SELECT DISTINCT too FROM transfers WHERE {inband} AND frm IN (SELECT addr FROM wallets WHERE kind IN {ok})")]
    print(f"Classifying {len(receivers):,} receivers of smart-wallet senders...", file=sys.stderr)
    classify_code(rpc, c, receivers)
    mark_4337(hs, c)
    print("Classification complete.", file=sys.stderr)


def final_pairs_sql():
    ok = "('7702','Safe','4337')"
    return f"""SELECT t.* FROM transfers t
      JOIN wallets ws ON ws.addr = t.frm AND ws.kind IN {ok}
      JOIN wallets wr ON wr.addr = t.too AND wr.kind IN {ok}
      WHERE t.amt >= 1 AND t.amt <= 50000
        AND t.frm NOT IN (SELECT addr FROM infra) AND t.too NOT IN (SELECT addr FROM infra)"""


def phase_history(a, hs, rpc, c, chunk_size=200):
    """Full-history ERC-20 check. Batches HyperSync keeps rejecting are split; a wallet that still
    cannot be checked is recorded as unknown (other_sent = -1) and is NOT counted as USDC-only."""
    addrs = sorted({r[0] for r in c.execute(f"SELECT frm FROM ({final_pairs_sql()})")} |
                   {r[0] for r in c.execute(f"SELECT too FROM ({final_pairs_sql()})")})
    todo = [x for x in addrs if not c.execute("SELECT 1 FROM tokens WHERE addr=?", (x,)).fetchone()]
    print(f"Full-history token check for {len(todo):,} wallets...", file=sys.stderr)
    tip = hs.height()
    unknown = 0

    def check(chunk):
        nonlocal unknown
        padded = [pad(b2h(x)) for x in chunk]
        cset = {b2h(x) for x in chunk}
        body = {"logs": [{"topics": [[TRANSFER], padded]}, {"topics": [[TRANSFER], [], padded]}],
                "field_selection": {"log": ["address", "topic1", "topic2", "topic3"]}}
        sent, recv, nft = defaultdict(set), defaultdict(set), defaultdict(int)
        try:
            for logs, _, _ in hs.stream(body, 0, tip + 1):
                for lg in logs:
                    tok = lg["address"].lower()
                    f = unpad(lg["topic1"]) if lg.get("topic1") else None
                    t = unpad(lg["topic2"]) if lg.get("topic2") else None
                    if lg.get("topic3"):          # ERC-721 style (4 topics): NFT, counted separately
                        for w in (f, t):
                            if w in cset: nft[w] += 1
                        continue
                    if tok == USDC:
                        continue
                    if f in cset: sent[f].add(tok)
                    if t in cset: recv[t].add(tok)
        except RuntimeError as e:
            if len(chunk) > 1:
                print(f"\n  history batch of {len(chunk)} failed ({e}); splitting", file=sys.stderr)
                h = len(chunk) // 2
                check(chunk[:h]); check(chunk[h:])
                return
            unknown += 1
            c.execute("INSERT OR REPLACE INTO tokens VALUES(?,?,?,?)", (chunk[0], -1, -1, 0)); c.commit()
            return
        c.executemany("INSERT OR REPLACE INTO tokens VALUES(?,?,?,?)",
                      [(h2b(w), len(sent[w]), len(recv[w]), nft[w]) for w in cset])
        c.commit()

    for i in range(0, len(todo), chunk_size):
        check(todo[i:i + chunk_size])
        print(f"\r  {min(i + chunk_size, len(todo)):,}/{len(todo):,}", end="", file=sys.stderr)
    print("\nHistory check complete.", file=sys.stderr)
    if unknown:
        print(f"  {unknown:,} wallet(s) could not be checked and are excluded.", file=sys.stderr)


def phase_export(a, hs, rpc, c):
    funnel = []

    def step(name, rows):
        funnel.append((name, len(rows), round(sum(r[6] for r in rows), 2)))

    n_all, v_all = int(meta_get(c, "n_all", 0)), float(meta_get(c, "v_all", 0))
    funnel.append(("1 USDC transfers on Base in window", n_all, round(v_all, 2)))
    funnel.append(("2 minus dust (<$0.25), mint/burn, self-transfers",
                   int(meta_get(c, "n_nodust", 0)), round(float(meta_get(c, "v_nodust", 0)), 2)))
    r = c.execute("""SELECT COUNT(*), COALESCE(SUM(amt),0) FROM transfers WHERE amt>=1 AND amt<=50000
        AND frm NOT IN (SELECT addr FROM infra) AND too NOT IN (SELECT addr FROM infra)""").fetchone()
    funnel.append(("3 in $1-$50,000 and neither end is infrastructure (>=200 counterparties)", r[0], round(r[1], 2)))
    ok = "('7702','Safe','4337')"
    r = c.execute(f"""SELECT COUNT(*), COALESCE(SUM(t.amt),0) FROM transfers t JOIN wallets w ON w.addr=t.frm AND w.kind IN {ok}
        WHERE t.amt>=1 AND t.amt<=50000 AND t.frm NOT IN (SELECT addr FROM infra) AND t.too NOT IN (SELECT addr FROM infra)""").fetchone()
    funnel.append(("4 sender is 7702 / Safe 1-of-1 / 4337", r[0], round(r[1], 2)))
    pairs = c.execute(final_pairs_sql()).fetchall()
    step("5 both ends 7702 / Safe 1-of-1 / 4337", pairs)

    tok = {row[0]: row[1:] for row in c.execute("SELECT * FROM tokens")}
    kinds = {row[0]: row[1] for row in c.execute("SELECT addr, kind FROM wallets")}

    def uo_class(addr):
        t = tok.get(addr)
        if t is None or t[0] != 0:          # sent another token, or could not be checked (-1)
            return None
        return "strict" if t[1] == 0 else "spam_flag"

    pairs = [p for p in pairs if uo_class(p[4]) and uo_class(p[5])]
    step("6 both ends USDC-only over full history (received-only tokens flagged as spam)", pairs)
    step("6a  of which both ends strict (no other token ever)",
         [p for p in pairs if uo_class(p[4]) == "strict" and uo_class(p[5]) == "strict"])

    # address-poisoning look-alikes
    n = defaultdict(int)
    for p in pairs:
        n[(p[4], p[5])] += 1; n[(p[5], p[4])] += 1
    by_wallet = defaultdict(list)
    for (w, cp), k in n.items():
        by_wallet[w].append((cp, k))
    poison = set()
    for w, lst in by_wallet.items():
        for x, kx in lst:
            for y, ky in lst:
                hx, hy = x.hex(), y.hex()
                if x != y and hx[:4] == hy[:4] and hx[-4:] == hy[-4:] and kx <= ky:
                    poison.add(x)
    pairs = [p for p in pairs if p[4] not in poison and p[5] not in poison]
    step("7 minus address-poisoning look-alikes (final)", pairs)

    # transaction hashes for the final rows only (not downloaded in bulk)
    need = sorted({p[0] for p in pairs})
    txh = {}
    for i, blk in enumerate(need):
        froms = sorted({pad(b2h(p[4])) for p in pairs if p[0] == blk})
        body = {"logs": [{"address": [USDC], "topics": [[TRANSFER], froms]}],
                "field_selection": {"log": ["block_number", "log_index", "transaction_hash"]}}
        for logs, _, _ in hs.stream(body, blk, blk + 1):
            for lg in logs:
                txh[(lg["block_number"], lg["log_index"])] = h2b(lg["transaction_hash"])
        print(f"\r  tx hashes {i + 1:,}/{len(need):,}", end="", file=sys.stderr)
    print(file=sys.stderr)
    pairs = [(p[0], p[1], p[2], txh.get((p[0], p[1]), b""), p[4], p[5], p[6]) for p in pairs]

    med = defaultdict(list); pc = defaultdict(int); fanin = defaultdict(set)
    for p in pairs:
        med[p[4]].append(p[6]); pc[(p[4], p[5])] += 1; fanin[p[5]].add(p[4])
    med = {k: statistics.median(v) for k, v in med.items()}

    with open("candidates.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["block_time_utc", "tx_hash", "evt_index", "from", "to", "amount_usdc", "band",
                    "from_usdc_only", "to_usdc_only", "from_other_tokens", "to_other_tokens",
                    "from_has_userops", "to_has_userops", "sender_median_usdc", "pair_tx_count",
                    "receiver_distinct_senders"])
        for blk, li, ts, tx, frm, to, amt in sorted(pairs, key=lambda p: (p[0], p[1])):
            m = med[frm]
            band = "B" if amt < 50 else "A" if amt > 1000 else ("B" if m < 100 else "A")
            w.writerow([datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M:%S"), b2h(tx), li,
                        b2h(frm), b2h(to), round(amt, 6), band, uo_class(frm), uo_class(to),
                        tok[frm][1], tok[to][1], kinds[frm] == "4337", kinds[to] == "4337",
                        m, pc[(frm, to)], len(fanin[to])])
    with open("funnel.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["step", "transfers", "volume_usdc"])
        w.writerows(funnel)
    print(f"Window: {a.start} to {a.end} (end exclusive)")
    for s, k, v in funnel:
        print(f"  {s:<85} {k:>12,}  ${v:>16,.2f}")
    print("Wrote candidates.csv and funnel.csv. Next: python build_sheet.py candidates.csv --funnel funnel.csv --rpc <RPC>")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("phase", choices=["probe", "usdc", "classify", "history", "export"])
    ap.add_argument("--start", default="2026-01-01")
    ap.add_argument("--end", default="2026-12-01", help="exclusive")
    ap.add_argument("--rpc", default="https://mainnet.base.org")
    ap.add_argument("--hypersync", default="https://base.hypersync.xyz")
    ap.add_argument("--workers", type=int, default=4, help="parallel downloads for the usdc phase (env USDC_WORKERS)")
    a = ap.parse_args()
    c = db()
    hs = HyperSync(a.hypersync, load_token())
    rpc = RPC(a.rpc)
    {"probe": phase_probe, "usdc": phase_usdc, "classify": phase_classify,
     "history": phase_history, "export": phase_export}[a.phase](a, hs, rpc, c)


if __name__ == "__main__":
    main()
