# Agent Guide — `polymarket-bot`

## Blueprint

Read [`PLAN.md`](PLAN.md) before:
- Implementing unbuilt modules from the scaffold
- Changing Polymarket CLOB/wallet integration, strategy rules, dashboard auth, or Podman/Caddy deployment
- Running release verification

## Invariants

- **Polymarket V2 SDK (`polymarket-client>=0.24.0,<0.25.0`) & 3-route settlement:** Pass `wallet=holder_address` explicitly to `AsyncSecureClient.create(private_key=..., wallet=...)` (omitting `wallet=` defaults to CREATE2 Deposit Wallet `type=3`) and verify `client.wallet` and `client.wallet_type`. Never instantiate `AsyncSecureClient`, deploy wallets, sign, broadcast, or call `send_order_heartbeat()` in `paper` mode, `doctor`, or tests. Normalize `OrderBook` levels immediately (`OrderBookSnapshot.from_levels`, because SDK 0.24.0 puts `best_bid = bids[-1]` and `best_ask = asks[-1]`). Persist `protocol_version` and `settlement_route` (`v1_standard`, `v1_negrisk`, `v2_exchange_v3`) on every order and position.
- **Polygon collateral, bounded approvals & single chain sender:** Track all four Polygon assets (`pUSD`, `USDC.e`, native `USDC`, `POL`) separately. `CollateralOnramp` (`0x93070a847efEf7F70739046A929D47a521F5B8ee`) wraps `USDC.e` only; unwrap `pUSD -> USDC.e` before outbound payouts or explicitly display the arriving token. Verify `CTF` address checksum (`0x4D97DCd97eC945f40cF65F87097ACe5EA0476045`). Avoid `setup_trading_approvals()` / `place_*_order` auto-approvals; use `create_limit_order()` / `create_market_order()` + `post_order(s)` with bounded approvals routed through a single `asyncio.Lock` chain queue + `chain_tx_journal` persisted before broadcast. Never fall back to a signer EOA for another holder's operations (`is_proxy=True`).
- **Quant, fee-aware execution & reconciliation:** Compute dynamic non-linear taker fees from `FeeSchedule` (`shares * rate * (p * (1 - p)) ** exponent`; makers pay 0 when `taker_only=True`). Walk L2 depth in `Decimal` for both live quotes and paper fills. Restrict binary arbitrage to complementary outcomes of the same single condition/version/ledger (excluding NegRisk "Other" placeholders) using FOK legs and bounded unmatched-delta hedge/quarantine. Reconcile open orders, trades, positions, and pending nonces before enabling live risk.
- **Paper and live never mix:** Default `TRADING_MODE=paper`. Every financial table carries `mode`, every view shows one mode, and switching mode closes open `action_requests` and rejects cross-mode confirmations.
- **Stop and pause:** Persist `engine_state` (`running` | `paused` | `stopped`, `reason`, `resumes_at`) in SQLite `runtime_settings` and load it before any loop starts. Stop needs no confirmation, cancels owned orders, and reports any orders it could not cancel (`not_cancelled`).
- **Moving money (human-confirmed & idempotent):** Every outbound transfer uses one `withdrawals` record (`pending -> sending -> sent -> confirmed | failed | rejected | expired`), claimed atomically in SQL (`rowcount == 1`). Require password re-entry in live mode, show unshortened 4-char grouped EIP-55 addresses, and allow Telegram withdrawal confirmation only to known addresses in a private chat matching both `TELEGRAM_CHAT_ID` and `TELEGRAM_USER_ID`.
- **Online Caddy HTTPS security:** Bind the container port strictly to host loopback (`127.0.0.1:${HOST_PORT:-8090}:8080`), configure Caddy reverse proxy with `lb_try_duration 15s` and `flush_interval -1` for `/api/events` SSE, configure `--forwarded-allow-ips` strictly for the verified proxy peer, protect every `/api/*` route except `/api/auth/login` (`/` and `/static/<build-hash>/*` are public and hold no private data; `/healthz` is public) with PBKDF2-HMAC-SHA256 (`>= 600,000` iterations) + HMAC `HttpOnly; SameSite=Strict` session cookies + `X-CSRF-Token` on mutations + trusted-proxy-aware login rate limiting, keep `.env` / `data/wallet.json` / `data/session.secret` at mode `0600`, and redact secrets and URL tokens in logs and settings responses.
- **Dashboard is zero-build:** Native ES modules in `src/polybot/web/static`, served from `/static/<build-hash>/`. No npm, CDN, inline script, or inline style. Do not use `?v=`; nested imports drop it.
- **Untrusted text:** Market titles, headlines, and AI output reach the page as text nodes only, and links only as `http(s)`. Keep `require-trusted-types-for 'script'` in the CSP.
- **Live data:** `/api/events` sends whole slices (all on connect, then changed ones, plus `clock` at least every 15s). Only `stream.js` opens `EventSource` and only `api.js` calls `fetch`. Never show an action as done before the server confirms it.
- **Colour has fixed jobs:** Blue is the AI's estimate, teal and vermilion are gain and loss (always carrying `+` or `−`), amber needs attention, solid red is stopped or failed. Tokens live in `css/tokens.css`.
- **Debian/Ubuntu Podman deployment:** Keep `DefaultDependencies=false`, `UserNS=keep-id`, `:Z` volume mounts, and `Restart=always` in `deploy/polymarket-bot.container.template` (Podman `>= 4.4` Quadlet) and maintain a clean `systemd` service fallback for Podman `< 4.4`.

## Verification Commands

```bash
uv sync --dev
uv run ruff check src tests
uv run pytest -v
bash -n setup.sh
podman build -t localhost/polymarket-bot:latest -f Containerfile .
podman run --rm localhost/polymarket-bot:latest python -m polybot.cli doctor
```
