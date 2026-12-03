# Base USDC remittance-pattern pull

Public on-chain data: Base mainnet, native USDC (`0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913`).
The service pulls all USDC transfers in a date window from Envio HyperSync, keeps transfers where
**both ends** are smart wallets (EIP-7702, Safe with 1 owner and threshold 1, or ERC-4337 with
EntryPoint v0.6/v0.7 UserOp activity) that have used **only USDC** over their full token history,
and builds a spreadsheet. It runs by itself on Railway and resumes after any restart.

The total is whatever the filters produce. Nothing is tuned toward a target.

## Pipeline

| Phase | What it does |
|---|---|
| `usdc` | Every USDC Transfer in the window. Dust (< $0.25) and amounts outside $1–$50,000 are counted, not stored. |
| `classify` | Infrastructure out (≥ 200 counterparties). `eth_getCode`: 7702 (`0xef0100…`), Safe (`a619486e` + `getOwners`/`getThreshold` = 1/1), 4337 (UserOperationEvent sender). |
| `history` | Full-history ERC-20 Transfer scan for surviving wallets. Any non-USDC token sent = out; tokens only received = kept, flagged as spam. NFTs ignored. |
| `export` | Poisoning look-alikes out, bands A/B, `candidates.csv` + `funnel.csv`. |
| `sheet` | `base_usdc_remittance.xlsx`: Summary, Funnel, Transactions, Wallets. |

## Deploy on Railway

1. Push this folder to a **private** GitHub repo.
2. Railway → New Project → Deploy from GitHub repo → pick the repo. It builds from the `Dockerfile`.
3. In the service: **Settings → Volumes → Add volume**, mount path `/data`.
   The database can reach tens of GB for a full year. Hobby volumes are capped at 5 GB, so use the Pro plan.
4. **Variables** tab:
   - `HYPERSYNC_TOKEN`: your Envio HyperSync token
   - `ACCESS_KEY`: a long random string (protects the endpoints)
   - `START_DATE` = `2025-12-01`, `END_DATE` = `2026-12-01` (end is exclusive)
   - optional: `RPC_URL` (default `https://mainnet.base.org`), `USDC_WORKERS` (parallel downloads, default 4)
5. **Settings → Networking → Generate Domain**.

Changing `START_DATE`/`END_DATE` later wipes the old data and starts over.

## Endpoints

Replace `YOUR-APP` and `KEY`:

- `https://YOUR-APP.up.railway.app/status?key=KEY`: phase, % done, ETA, transfers seen, funnel when ready
- `https://YOUR-APP.up.railway.app/logs?key=KEY&n=100`: recent log lines
- `https://YOUR-APP.up.railway.app/download/candidates.csv?key=KEY`
- `https://YOUR-APP.up.railway.app/download/funnel.csv?key=KEY`
- `https://YOUR-APP.up.railway.app/download/sheet.xlsx?key=KEY`
- `/health`: no key, for Railway's health check

## Run locally

```
pip install -r requirements.txt
cp .env.example .env      # fill in HYPERSYNC_TOKEN and ACCESS_KEY
python -u app.py          # then open http://localhost:8080/status?key=YOUR_KEY
```

## Known limits

- No CEX/DeFi/ENS label list: non-wallet contracts are removed by the wallet-type rule, but `.eth`/Basename names are not checked.
- Infrastructure is counted on $1–$50,000 transfers only.
- Wallet type is read at the latest block, not at transfer time.
- `match_probability` is a heuristic pattern score, not a calibrated probability.
- Bands overlap in $50–$1,000; those rows are banded by the sender's median ticket (< $100 = B).

## Preview on partial data

While the main download runs, you can test the full filter chain on what has been downloaded so far:

- `GET /preview/start?key=KEY&max_senders=20000` starts it (checks up to that many senders; a random sample if there are more)
- `GET /preview?key=KEY` shows progress, the funnel, matched transfers and their volume
- `GET /download/preview_candidates.csv?key=KEY` downloads the matched rows

It reads the main database without changing it, and covers only the blocks downloaded so far.
