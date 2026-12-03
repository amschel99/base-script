#!/usr/bin/env python3
"""
Runs the Base USDC remittance-pattern pipeline in the background and serves
progress + downloads over HTTP. Built for Railway (listens on $PORT, data on a volume).

Endpoints (all except /health need ?key=ACCESS_KEY):
  GET /health                      -> "ok"
  GET /status?key=...              -> JSON: current phase, % done, ETA, rows, funnel when ready
  GET /logs?key=...&n=200          -> last log lines (plain text)
  GET /download/candidates.csv?key=...
  GET /download/funnel.csv?key=...
  GET /download/sheet.xlsx?key=...
"""
import json, os, sqlite3, subprocess, sys, threading, time
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

HERE = os.path.dirname(os.path.abspath(__file__))

# local runs: read .env next to this file (Railway passes Variables as real env vars)
_envf = os.path.join(HERE, ".env")
if os.path.exists(_envf):
    for _l in open(_envf, encoding="utf-8"):
        _l = _l.strip()
        if _l and not _l.startswith("#") and "=" in _l:
            _k, _v = _l.split("=", 1)
            os.environ.setdefault(_k.strip(), _v.strip().strip('"').strip("'"))
DATA = os.environ.get("DATA_DIR") or os.environ.get("RAILWAY_VOLUME_MOUNT_PATH") or os.path.join(HERE, "data")
START = os.environ.get("START_DATE", "2025-12-01")
END = os.environ.get("END_DATE", "2026-12-01")            # exclusive
RPC = os.environ.get("RPC_URL", "https://mainnet.base.org")
HYPERSYNC = os.environ.get("HYPERSYNC_URL", "https://base.hypersync.xyz")
ACCESS_KEY = os.environ.get("ACCESS_KEY", "")
PORT = int(os.environ.get("PORT", "8080"))

os.makedirs(DATA, exist_ok=True)
STATE_FILE = os.path.join(DATA, "state.json")
LOG_FILE = os.path.join(DATA, "pipeline.log")
DB_FILE = os.path.join(DATA, "pull.db")
FILES = {"candidates.csv": "candidates.csv", "funnel.csv": "funnel.csv", "sheet.xlsx": "base_usdc_remittance.xlsx",
         "preview_candidates.csv": "preview/candidates.csv", "preview_funnel.csv": "preview/funnel.csv",
         "preview_smart_wallets.csv": "preview/smart_wallets.csv"}

last_day = (datetime.strptime(END, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() - 86400)
LAST_DAY = datetime.fromtimestamp(last_day, timezone.utc).strftime("%Y-%m-%d")

PHASES = [
    ("usdc", [sys.executable, "-u", os.path.join(HERE, "hypersync_pull.py"), "usdc", "--start", START, "--end", END,
              "--rpc", RPC, "--hypersync", HYPERSYNC]),
    ("classify", [sys.executable, "-u", os.path.join(HERE, "hypersync_pull.py"), "classify", "--start", START, "--end", END,
                  "--rpc", RPC, "--hypersync", HYPERSYNC]),
    ("history", [sys.executable, "-u", os.path.join(HERE, "hypersync_pull.py"), "history", "--start", START, "--end", END,
                 "--rpc", RPC, "--hypersync", HYPERSYNC]),
    ("export", [sys.executable, "-u", os.path.join(HERE, "hypersync_pull.py"), "export", "--start", START, "--end", END,
                "--rpc", RPC, "--hypersync", HYPERSYNC]),
    ("sheet", [sys.executable, "-u", os.path.join(HERE, "build_sheet.py"), "candidates.csv", "--funnel", "funnel.csv",
               "--rpc", RPC, "--start", START, "--end", LAST_DAY]),
]

log_tail = deque(maxlen=2000)
PREVIEW_DIR = os.path.join(DATA, "preview")
preview_proc = None
preview_tail = deque(maxlen=400)
lock = threading.Lock()
rate_samples = deque(maxlen=120)   # (time, next_block) for ETA


def log(line):
    line = line.rstrip()
    if not line:
        return
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    with lock:
        log_tail.append(f"{stamp}  {line}")
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(f"{stamp}  {line}\n")


def load_state():
    try:
        with open(STATE_FILE) as f:
            st = json.load(f)
    except Exception:
        st = {}
    if st.get("window") != [START, END]:
        # different window than the data on disk: start clean
        if os.path.exists(DB_FILE) and st:
            log(f"Window changed {st.get('window')} -> {[START, END]}; clearing old data.")
            for fn in os.listdir(DATA):
                if fn.startswith("pull.db") or fn in FILES.values() or fn == "state.json":
                    os.remove(os.path.join(DATA, fn))
        st = {"window": [START, END], "done": [], "current": None, "error": None,
              "started": datetime.now(timezone.utc).isoformat(), "finished": None}
    return st


def save_state(st):
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(st, f, indent=2)
    os.replace(tmp, STATE_FILE)


STATE = None


def run_pipeline():
    global STATE
    STATE = load_state()
    if not os.environ.get("HYPERSYNC_TOKEN"):
        STATE["error"] = "HYPERSYNC_TOKEN is not set (Railway > Variables)."
        log(STATE["error"]); save_state(STATE); return
    log(f"Pipeline start. Window {START} -> {END} (end exclusive). Data dir: {DATA}")
    for name, cmd in PHASES:
        if name in STATE["done"]:
            continue
        attempt = 0
        while True:
            attempt += 1
            STATE["current"], STATE["error"] = name, None
            save_state(STATE)
            log(f"=== phase {name} (attempt {attempt}) ===")
            p = subprocess.Popen(cmd, cwd=DATA, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                 env=os.environ.copy(), text=True, bufsize=1)
            buf = ""
            while True:
                ch = p.stdout.read(1)
                if ch == "":
                    break
                if ch in "\r\n":
                    if buf.strip():
                        # progress lines rewrite in place: keep only the latest one in memory
                        if ch == "\r":
                            with lock:
                                log_tail.append(f"[progress] {buf.strip()}")
                        else:
                            log(buf)
                    buf = ""
                else:
                    buf += ch
            if buf.strip():
                log(buf)
            rc = p.wait()
            if rc == 0:
                STATE["done"].append(name)
                save_state(STATE)
                log(f"=== phase {name} done ===")
                break
            STATE["error"] = f"phase {name} exited with code {rc}; retrying in 60s (resumes where it stopped)"
            save_state(STATE)
            log(STATE["error"])
            if attempt >= 50:
                log("Too many failures; stopping. Check /logs."); return
            time.sleep(60)
    STATE["current"] = None
    STATE["finished"] = datetime.now(timezone.utc).isoformat()
    save_state(STATE)
    log("Pipeline finished. Downloads are ready.")


def start_preview(max_senders, wallets_only=False, seed=42):
    global preview_proc
    if preview_proc and preview_proc.poll() is None:
        return False
    preview_tail.clear()
    cmd = [sys.executable, "-u", os.path.join(HERE, "preview.py"), "--db", DB_FILE, "--out", PREVIEW_DIR,
           "--rpc", RPC, "--hypersync", HYPERSYNC, "--max-senders", str(max_senders),
           "--start", START, "--end", END, "--seed", str(seed)] + (["--wallets-only"] if wallets_only else [])
    preview_proc = subprocess.Popen(cmd, cwd=DATA, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    env=os.environ.copy(), text=True, bufsize=1)

    def pump(p):
        buf = ""
        while True:
            ch = p.stdout.read(1)
            if ch == "":
                break
            if ch in "\r\n":
                if buf.strip():
                    preview_tail.append(buf.strip())
                buf = ""
            else:
                buf += ch
        if buf.strip():
            preview_tail.append(buf.strip())
        preview_tail.append(f"[exit code {p.wait()}]")
    threading.Thread(target=pump, args=(preview_proc,), daemon=True).start()
    return True


def db_progress():
    """Read progress of the USDC phase straight from pull.db (safe while it is being written)."""
    if not os.path.exists(DB_FILE):
        return {}
    try:
        c = sqlite3.connect(DB_FILE, timeout=5)   # normal connection so it sees the latest WAL commits
        meta = dict(c.execute("SELECT k, v FROM meta").fetchall())
        c.close()
    except Exception as e:
        return {"db_error": str(e)}
    out = {}
    win = meta.get(f"window:{START}:{END}")
    if win:
        a, b = map(int, win.split(","))
        nxt = int(meta.get("usdc_next", a))
        now = time.time()
        if not rate_samples or rate_samples[-1][1] != nxt:
            rate_samples.append((now, nxt))
        pct = (nxt - a) / max(1, b - a) * 100
        eta = None
        if len(rate_samples) >= 2:
            (t0, b0), (t1, b1) = rate_samples[0], rate_samples[-1]
            if b1 > b0 and t1 > t0:
                eta = round((b - nxt) / ((b1 - b0) / (t1 - t0)) / 3600, 2)
        out.update({"usdc_blocks": [a, b], "usdc_next_block": nxt, "usdc_percent": round(pct, 2),
                    "usdc_eta_hours_recent_rate": eta,
                    "usdc_transfers_seen": int(meta.get("n_all", 0)),
                    "usdc_volume_seen": round(float(meta.get("v_all", 0)), 2)})
    return out


def read_funnel():
    fp = os.path.join(DATA, "funnel.csv")
    if not os.path.exists(fp):
        return None
    import csv
    with open(fp, newline="") as f:
        return list(csv.DictReader(f))


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json"):
        b = body if isinstance(body, bytes) else body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        if u.path == "/health":
            return self._send(200, "ok", "text/plain")
        if not ACCESS_KEY or q.get("key", [""])[0] != ACCESS_KEY:
            return self._send(401, json.dumps({"error": "missing or wrong ?key= (set ACCESS_KEY in Railway Variables)"}))
        if u.path in ("/", "/status"):
            st = STATE or {}
            body = {
                "label": "Public on-chain data: Base mainnet, native USDC",
                "window": {"start": START, "end_exclusive": END},
                "phases": [n for n, _ in PHASES],
                "done": st.get("done", []),
                "current_phase": st.get("current"),
                "error": st.get("error"),
                "started": st.get("started"),
                "finished": st.get("finished"),
                "usdc": db_progress(),
                "last_progress": next((l for l in reversed(log_tail) if "%" in l and "rows so far" in l), None),
                "checked_at": datetime.now(timezone.utc).isoformat(),
                "downloads": {k: f"/download/{k}?key=..." for k, fn in FILES.items()
                              if os.path.exists(os.path.join(DATA, fn))},
                "funnel": read_funnel(),
                "disk_used_gb": round(sum(os.path.getsize(os.path.join(DATA, f)) for f in os.listdir(DATA)
                                          if os.path.isfile(os.path.join(DATA, f))) / 1e9, 2),
            }
            return self._send(200, json.dumps(body, indent=2))
        if u.path == "/preview/stop":
            if preview_proc and preview_proc.poll() is None:
                preview_proc.terminate()
                return self._send(200, json.dumps({"stopped": True}))
            return self._send(200, json.dumps({"stopped": False, "note": "no preview running"}))
        if u.path == "/preview/start":
            n = int(q.get("max_senders", ["20000"])[0])
            started = start_preview(n, q.get("mode", [""])[0] == "wallets", int(q.get("seed", ["42"])[0]))
            return self._send(200, json.dumps({"started": started,
                "note": "already running" if not started else "preview running on data downloaded so far",
                "check": "/preview?key=..."}))
        if u.path == "/preview":
            running = bool(preview_proc and preview_proc.poll() is None)
            res = {"running": running, "log": list(preview_tail)[-25:]}
            mp = os.path.join(PREVIEW_DIR, "preview_meta.json")
            if os.path.exists(mp):
                res["meta"] = json.load(open(mp))
            sw = os.path.join(PREVIEW_DIR, "smart_wallets.csv")
            if os.path.exists(sw):
                import csv
                ws = list(csv.DictReader(open(sw, newline="")))
                res["smart_wallets_found"] = len(ws)
                res["smart_wallets_by_type"] = {k: sum(1 for r in ws if r["account_type"] == k)
                                                for k in sorted({r["account_type"] for r in ws})}
                res["smart_wallets_download"] = "/download/preview_smart_wallets.csv?key=..."
                res["smart_wallets_sample"] = ws[:30]
            fp = os.path.join(PREVIEW_DIR, "funnel.csv")
            if os.path.exists(fp) and not running:
                import csv
                res["funnel"] = list(csv.DictReader(open(fp, newline="")))
                cp = os.path.join(PREVIEW_DIR, "candidates.csv")
                if os.path.exists(cp):
                    rows = list(csv.DictReader(open(cp, newline="")))
                    res["matched_transfers"] = len(rows)
                    res["matched_volume_usdc"] = round(sum(float(r["amount_usdc"]) for r in rows), 2)
                    res["matched_sample"] = [{k: r[k] for k in ("block_time_utc", "tx_hash", "from", "to",
                                              "amount_usdc", "band", "from_usdc_only", "to_usdc_only")}
                                             for r in rows[:50]]
                    res["download"] = "/download/preview_candidates.csv?key=..."
            return self._send(200, json.dumps(res, indent=2))
        if u.path == "/peek":
            # latest raw transfers stored so far (unclassified: not yet filtered for wallet type or USDC-only)
            n = min(int(q.get("n", ["20"])[0]), 500)
            if not os.path.exists(DB_FILE):
                return self._send(200, json.dumps({"stored": [], "note": "no data yet"}))
            try:
                c = sqlite3.connect(DB_FILE, timeout=5)
                rows = c.execute("SELECT blk, ts, frm, too, amt FROM transfers ORDER BY blk DESC, li DESC LIMIT ?",
                                 (n,)).fetchall()
                wallets = dict(c.execute("SELECT kind, COUNT(*) FROM wallets GROUP BY kind").fetchall()) \
                    if c.execute("SELECT name FROM sqlite_master WHERE name='wallets'").fetchone() else {}
                c.close()
            except Exception as e:
                return self._send(500, json.dumps({"error": str(e)}))
            out = [{"block": b, "time_utc": datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                    "from": "0x" + f.hex(), "to": "0x" + t2.hex(), "amount_usdc": round(a_, 6)}
                   for b, t, f, t2, a_ in rows]
            return self._send(200, json.dumps({
                "note": "Raw $1-$50,000 USDC transfers stored so far. Not yet filtered: wallet types and USDC-only "
                        "are checked in the classify/history phases after the download finishes.",
                "wallet_types_classified_so_far": wallets,
                "latest_stored": out}, indent=2))
        if u.path == "/logs":
            n = int(q.get("n", ["200"])[0])
            with lock:
                lines = list(log_tail)[-n:]
            return self._send(200, "\n".join(lines), "text/plain; charset=utf-8")
        if u.path.startswith("/download/"):
            name = u.path.split("/download/", 1)[1]
            if name not in FILES:
                return self._send(404, json.dumps({"error": "unknown file", "files": list(FILES)}))
            fp = os.path.join(DATA, FILES[name])
            if not os.path.exists(fp):
                return self._send(404, json.dumps({"error": "not ready yet; check /status"}))
            ctype = "text/csv" if name.endswith(".csv") else \
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Disposition", f'attachment; filename="{os.path.basename(name)}"')
            self.send_header("Content-Length", str(os.path.getsize(fp)))
            self.end_headers()
            with open(fp, "rb") as f:
                while chunk := f.read(1 << 20):
                    self.wfile.write(chunk)
            return
        self._send(404, json.dumps({"error": "not found"}))


def main():
    if not ACCESS_KEY:
        print("WARNING: ACCESS_KEY not set; every endpoint except /health will refuse requests.", file=sys.stderr)
    threading.Thread(target=run_pipeline, daemon=True).start()
    print(f"Serving on :{PORT}, data in {DATA}", file=sys.stderr)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
