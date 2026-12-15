# Polymarket 24/7 AI Trading & Autonomous Wallet Bot (`polybot`)

Autonomous 24/7 Polymarket watcher, multi-provider AI forecaster, depth- and fee-aware hybrid quant/arbitrage trader, Polygon wallet manager (with human-in-the-loop funding & profit payout confirmations), and quiet-cockpit Web Dashboard designed for **Debian & Ubuntu** hosts running **rootless Podman** + **Caddy automatic HTTPS**.

> **Release status** — v0.1.0 integrates the paper engine, dashboard, custody and deployment tools. The automated suite uses offline exchange and Polygon fixtures. Live trading requires independent account eligibility and deployment checks.

## Architecture Highlights

* **Polymarket V2 SDK (`polymarket-client 0.24.x`) & 3-Route Settlement:** Explicit wallet binding (`wallet=holder_address`), reversed-book normalization, and persisted routing across `v1_standard` (CTF Exchange V2), `v1_negrisk` (Neg Risk CTF Exchange), and `v2_exchange_v3` (`ExchangeV3` / `PositionManager` / `Router`).
* **Multi-Choice AI & Live Research:** OpenAI-compatible APIs (OpenAI, DeepSeek, OpenRouter, Groq, xAI, local `llama.cpp` / `vLLM` / Ollama), native Anthropic Claude, and native Google Gemini (with optional fallback routing), fed by built-in free RSS/Google News, optional SearXNG, and optional Tavily/Exa/Brave search. Uses Bayesian market-prior anchoring, log-odds shrinkage, numbered source citations, pre-LLM trigger gating, and daily call/budget caps.
* **Depth- & Fee-Adjusted Hybrid Trading Engine:** Exact non-linear `FeeSchedule` taker fee math (`rate * (p * (1 - p)) ** exponent`), `Decimal` L2 orderbook depth walking, maker-first (`post_only`) directional entries, single-condition FOK binary arbitrage with bounded unmatched-delta leg-risk controls, event & category correlation caps, capital-velocity hurdle, and persistent `running` / `paused` / `stopped` engine states (where **Pause** keeps exits running and **Stop** cancels open orders and signs nothing until resumed).
* **Autonomous Wallet Lifecycle + Idempotent Confirmations:** Tracks `pUSD`, `USDC.e`, native `USDC`, and `POL` gas separately. Direct `CollateralOnramp` wraps `USDC.e` only; payouts unwrap `pUSD -> USDC.e` or clearly name the arriving token. Bounded approvals and a single serialized `chain_tx_journal` sender prevent duplicate nonces or silent over-approvals. Verify wallet eligibility (allowlist, closed-only status, and geoblock) before funding live capital.
* **Quiet-Cockpit Zero-Build Dashboard & Caddy HTTPS:** Loopback-bound (`127.0.0.1:8090`) behind Caddy TLS (`lb_try_duration 15s`, SSE `flush_interval -1`) with PBKDF2-HMAC-SHA256 auth, session-bound CSRF, strict Trusted Types CSP, slice-based SSE, Decision Inspector (`#/decisions/<id>`), and an idempotent review-then-confirm withdrawal flow.

## Developer & Debian/Ubuntu VPS Commands

```bash
# Install locked dependencies (Python 3.12) & verify SDK
uv sync --dev

# Run lint and test suite
uv run ruff check src tests
uv run pytest -v

# Check environment & diagnostics
uv run polybot doctor
uv run python -m polybot.cli doctor

# Interactive Debian/Ubuntu VPS setup wizard (generates .env and deploy/rendered/)
./setup.sh

# Build & verify Podman container
podman build --format docker -t localhost/polymarket-bot:latest -f Containerfile .
podman run --rm localhost/polymarket-bot:latest python -m polybot.cli doctor
```

## Safety Notes

* Run `./setup.sh` as the intended rootless Podman user. Rootful setup creates or reuses a dedicated non-login `polybot` account. The wizard uses Docker image format to retain the health check. Podman's default OCI format drops that metadata.
* Keep `.env` and wallet secrets owner-only. Generate a new dashboard verifier with `polybot hash-password` if an older one has fewer than 600,000 iterations. Set `FORWARDED_ALLOW_IPS` only to measured proxy peers. An empty value trusts none.
* For an allowlisted EOA, set `POLYMARKET_VERIFIED_EOA` to the independently verified funding address. Check the region from the deployment host. Login and password confirmation precede dashboard activation. The live adapter checks the holder, account restrictions, balances, collateral authorization and reconciliation before enabling entries. A failed region check blocks live operation.
* Automatic wrapping requires both `AUTO_WRAP_COLLATERAL=true` and `POLYMARKET_ALLOW_APPROVALS=true` on a live EOA. Only a reserved order's pUSD shortfall can be wrapped from USDC.e. The conversion can settle even if the order later fails. ERC-1155 operator grants cover the entire ledger and require separate authorization.
* Back up the ledger before upgrading. The event log gains a mode column. Earlier events without a known mode remain in SQLite and are hidden from the dashboard. Draft a fresh withdrawal if an older preview is missing the review fingerprint.

* **Paper Default:** `TRADING_MODE=paper` never instantiates `AsyncSecureClient`, never signs transactions, and isolates all financial records from `live`.
* **Uncertain Orders or Transfers:** If an order submission or on-chain broadcast times out, `polybot` records the intent/nonce in SQLite (`orders` / `chain_tx_journal` / `withdrawals`) and halts or quarantines the record for reconciliation rather than blindly retrying with a fresh nonce.
* **Backup & Restore:** Back up `data/polybot.sqlite3` (using SQLite online backup while WAL is active) and your encrypted wallet keystore offline (`0600` permissions). Never commit `.env` or `data/`.
