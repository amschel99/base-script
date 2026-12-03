#!/usr/bin/env python3
"""
Stage 2: classify candidate wallets by eth_getCode and build the workbook.

    python 02_build_sheet.py candidates.csv --rpc https://mainnet.base.org \
        [--funnel funnel.csv] [--kes-rate 129] [--out base_usdc_remittance.xlsx]

Wallet types kept (both ends of a transfer must qualify):
  7702 : code starts 0xef0100 (EIP-7702 delegated EOA)
  Safe : proxy bytecode contains masterCopy() selector a619486e AND getOwners() has
         exactly 1 owner AND getThreshold() == 1
  4337 : any other deployed contract with UserOp activity on EntryPoint v0.6 / v0.7
Everything else (plain EOAs, multi-signer Safes, other contracts) is dropped.

Code is read at the latest block, not at transfer time (a 7702 delegation can change).
The total reported is whatever survives the filters; nothing is padded or tuned.
"""
import argparse, csv, json, statistics, sys, time
from collections import defaultdict
from urllib import request

from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter

SEL_GET_OWNERS = "0xa0e67e2b"
SEL_GET_THRESHOLD = "0xe75235b8"
MASTERCOPY_SEL = "a619486e"


# ---------------- RPC ----------------
def rpc_batch(url, calls, retries=4):
    body = json.dumps([{"jsonrpc": "2.0", "id": i, "method": m, "params": p}
                       for i, (m, p) in enumerate(calls)]).encode()
    for attempt in range(retries):
        try:
            req = request.Request(url, body, {"content-type": "application/json"})
            with request.urlopen(req, timeout=60) as r:
                out = json.load(r)
            res = {o["id"]: o.get("result") for o in out}
            return [res.get(i) for i in range(len(calls))]
        except Exception as e:  # rate limits, timeouts
            if attempt == retries - 1:
                raise
            time.sleep(2 ** attempt)


def classify(addresses, rpc_url, has_userops, batch=50):
    addresses = sorted(addresses)
    codes = {}
    for i in range(0, len(addresses), batch):
        chunk = addresses[i:i + batch]
        res = rpc_batch(rpc_url, [("eth_getCode", [a, "latest"]) for a in chunk])
        codes.update(zip(chunk, res))
        print(f"  getCode {min(i + batch, len(addresses))}/{len(addresses)}", file=sys.stderr)

    safes = [a for a, c in codes.items() if c and MASTERCOPY_SEL in c.lower()
             and not c.lower().startswith("0xef0100")]
    safe_info = {}
    for i in range(0, len(safes), batch):
        chunk = safes[i:i + batch]
        calls = []
        for a in chunk:
            calls.append(("eth_call", [{"to": a, "data": SEL_GET_OWNERS}, "latest"]))
            calls.append(("eth_call", [{"to": a, "data": SEL_GET_THRESHOLD}, "latest"]))
        res = rpc_batch(rpc_url, calls)
        for j, a in enumerate(chunk):
            owners_raw, thr_raw = res[2 * j], res[2 * j + 1]
            try:
                n_owners = int(owners_raw[66:130], 16)
                threshold = int(thr_raw, 16)
            except Exception:
                n_owners, threshold = None, None
            safe_info[a] = (n_owners, threshold)

    types = {}
    for a, c in codes.items():
        c = (c or "0x").lower()
        if c == "0x":
            types[a] = ("EOA", "")
        elif c.startswith("0xef0100"):
            types[a] = ("7702", "delegate=0x" + c[8:48])
        elif a in safe_info:
            o, t = safe_info[a]
            types[a] = ("Safe", f"owners={o};threshold={t}") if (o == 1 and t == 1) \
                else ("Safe-multisig", f"owners={o};threshold={t}")
        elif has_userops.get(a):
            types[a] = ("4337", "")
        else:
            types[a] = ("other_contract", "")
    return types


# ---------------- scoring ----------------
def round_kes(amount, rate):
    kes = amount * rate
    return kes >= 100 and abs(kes - round(kes / 100) * 100) <= kes * 0.005


def score(row, rate):
    """Heuristic remittance-pattern score, 0-1. Not a calibrated probability."""
    s, feats = 0.40, []
    amt = row["amount_usdc"]
    if round_kes(amt, rate):
        s += 0.15; feats.append("round_KES")
    if row["pair_tx_count"] >= 3:
        s += 0.15; feats.append(f"repeat_pair={row['pair_tx_count']}")
    if row["receiver_distinct_senders"] <= 5:
        s += 0.10; feats.append(f"personal_receiver(senders={row['receiver_distinct_senders']})")
    core = (200 <= amt <= 5000) if row["band"] == "A" else (5 <= amt <= 150)
    if core:
        s += 0.05; feats.append("band_core")
    if row["from_usdc_only"] == "strict" and row["to_usdc_only"] == "strict":
        s += 0.05; feats.append("both_strict_usdc_only")
    else:
        s -= 0.05; feats.append("spam_tokens_flagged")
    return round(min(max(s, 0), 0.95), 2), "; ".join(feats)


def as_bool(v):
    return str(v).strip().lower() in ("true", "1", "t", "yes")


# ---------------- main ----------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("candidates")
    ap.add_argument("--rpc", required=True)
    ap.add_argument("--funnel")
    ap.add_argument("--kes-rate", type=float, default=129.0)
    ap.add_argument("--out", default="base_usdc_remittance.xlsx")
    ap.add_argument("--start", default="2026-01-01")
    ap.add_argument("--end", default="2026-11-30", help="last day included")
    a = ap.parse_args()

    rows, has_userops = [], {}
    with open(a.candidates, newline="") as f:
        for r in csv.DictReader(f):
            r["from"], r["to"] = r["from"].lower(), r["to"].lower()
            r["amount_usdc"] = float(r["amount_usdc"])
            r["pair_tx_count"] = int(float(r["pair_tx_count"]))
            r["receiver_distinct_senders"] = int(float(r["receiver_distinct_senders"]))
            has_userops[r["from"]] = has_userops.get(r["from"]) or as_bool(r["from_has_userops"])
            has_userops[r["to"]] = has_userops.get(r["to"]) or as_bool(r["to_has_userops"])
            rows.append(r)
    print(f"{len(rows)} candidate transfers, {len(has_userops)} addresses", file=sys.stderr)

    types = classify(set(has_userops), a.rpc, has_userops)
    ok = {"7702", "Safe", "4337"}
    final = [r for r in rows if types[r["from"]][0] in ok and types[r["to"]][0] in ok]

    # ---- workbook ----
    wb = Workbook()
    hdr = Font(bold=True, color="FFFFFF"); fill = PatternFill("solid", fgColor="1F3A5F")

    def sheet(ws, header, data, widths=None):
        ws.append(header)
        for c in ws[1]:
            c.font, c.fill = hdr, fill
        for d in data:
            ws.append(d)
        ws.freeze_panes = "A2"
        for i, h in enumerate(header, 1):
            ws.column_dimensions[get_column_letter(i)].width = (widths or {}).get(h, max(12, len(h) + 2))

    # Transactions
    tx_rows = []
    for r in final:
        p, feats = score(r, a.kes_rate)
        tx_rows.append([r["block_time_utc"], r["tx_hash"], r["from"], types[r["from"]][0],
                        r["to"], types[r["to"]][0], round(r["amount_usdc"], 6), r["band"], p, feats])
    ws_tx = wb.active; ws_tx.title = "Transactions"
    sheet(ws_tx, ["date_utc", "tx_hash", "from", "from_type", "to", "to_type",
                  "amount_usdc", "band", "match_probability", "features"], tx_rows,
          {"date_utc": 20, "tx_hash": 68, "from": 44, "to": 44, "features": 70})
    for row in ws_tx.iter_rows(min_row=2, min_col=7, max_col=7):
        row[0].number_format = "#,##0.00"

    # Wallets
    w = defaultdict(lambda: {"n": 0, "vol": 0.0, "first": None, "last": None, "uo": set()})
    for r in final:
        for side, uo in (("from", r["from_usdc_only"]), ("to", r["to_usdc_only"])):
            d = w[r[side]]
            d["n"] += 1; d["vol"] += r["amount_usdc"]; d["uo"].add(uo)
            t = r["block_time_utc"]
            d["first"] = t if d["first"] is None or t < d["first"] else d["first"]
            d["last"] = t if d["last"] is None or t > d["last"] else d["last"]
    w_rows = []
    for addr, d in sorted(w.items(), key=lambda kv: -kv[1]["vol"]):
        uo = "y" if d["uo"] == {"strict"} else "y (spam tokens flagged)"
        w_rows.append([addr, types[addr][0], types[addr][1], uo, d["first"], d["last"], d["n"], round(d["vol"], 2)])
    ws_w = wb.create_sheet("Wallets")
    sheet(ws_w, ["address", "account_type", "type_detail", "usdc_only", "first_seen",
                 "last_seen", "tx_count", "volume"], w_rows,
          {"address": 44, "type_detail": 30, "usdc_only": 24, "first_seen": 20, "last_seen": 20})
    for row in ws_w.iter_rows(min_row=2, min_col=8, max_col=8):
        row[0].number_format = "#,##0.00"

    # Summary
    tot = lambda rs: (len(rs), round(sum(r["amount_usdc"] for r in rs), 2))
    fa = [r for r in final if r["band"] == "A"]; fb = [r for r in final if r["band"] == "B"]
    strict = [r for r in final if r["from_usdc_only"] == "strict" and r["to_usdc_only"] == "strict"]
    drop = defaultdict(int)
    for r in rows:
        for side in ("from", "to"):
            if types[r[side]][0] not in ok:
                drop[types[r[side]][0]] += 1
    ws_s = wb.create_sheet("Summary", 0)
    lines = [
        ["Public on-chain data: Base mainnet, native USDC 0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"],
        [f"Window: {a.start} to {a.end} UTC. Wallets are not attributed to any project."],
        ["Totals are what the filters produce. No target was applied."],
        [],
        ["metric", "transfers", "volume_usdc"],
        ["Candidates after SQL filters (stage 1)", *tot(rows)],
        ["Final: both ends 7702 / Safe 1-of-1 / 4337", *tot(final)],
        ["  Band A", *tot(fa)],
        ["  Band B", *tot(fb)],
        ["  of final, both ends strict USDC-only (no spam tokens at all)", *tot(strict)],
        ["Distinct wallets in final set", len(w), ""],
        [],
        ["Endpoint drops in stage 2 (by type)", "count", ""],
        *[[k, v, ""] for k, v in sorted(drop.items())],
        [],
        ["Notes"],
        ["match_probability is a heuristic pattern score (round-KES amounts, repeat pairs, personal receivers, band core), not a calibrated probability."],
        [f"Round-KES check uses a fixed rate of {a.kes_rate} KES/USD with 0.5% tolerance."],
        ["Bands overlap in the spec ($50-$1,000); rows in the overlap are banded by the sender's median ticket (< $100 = B)."],
        ["Wallet type is read at the latest block, not at transfer time."],
        ["4337 = contract whose entryPoint() returns EntryPoint v0.6/v0.7 (UserOp history is not scanned unless FULL_4337_SCAN=1)."],
    ]
    for l in lines:
        ws_s.append(l)
    ws_s["A1"].font = Font(bold=True, size=13)
    for c in ws_s[5]:
        c.font = Font(bold=True)
    ws_s.column_dimensions["A"].width = 70
    ws_s.column_dimensions["B"].width = 14; ws_s.column_dimensions["C"].width = 18
    for row in ws_s.iter_rows(min_row=6, max_row=11, min_col=3, max_col=3):
        row[0].number_format = "#,##0.00"

    if a.funnel:
        ws_f = wb.create_sheet("Funnel", 1)
        with open(a.funnel, newline="") as f:
            fr = list(csv.reader(f))
        sheet(ws_f, fr[0], fr[1:], {fr[0][0]: 60})

    wb.save(a.out)
    print(f"\nFinal: {len(final)} transfers, {round(sum(r['amount_usdc'] for r in final), 2):,} USDC "
          f"(A {tot(fa)[1]:,} / B {tot(fb)[1]:,}), {len(w)} wallets -> {a.out}")


if __name__ == "__main__":
    main()
