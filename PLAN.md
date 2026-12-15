# Implementation Plan: 24/7 AI-Driven Polymarket Trading, Wallet-Management & Podman/Caddy Bot (`polybot` v0.1.0)

Build a standalone, production-ready autonomous **Polymarket** trading and wallet-management system (`polybot`) in this repository that watches markets 24/7, researches live news, forecasts event probabilities with user-selectable AI models, trades via hybrid AI + quant/arbitrage rules, autonomously manages its Polygon wallet (with proactive human-in-the-loop prompts to request deposits or confirm where to send earned profits), exposes a quiet-cockpit plain-English Web Dashboard designed to sit online behind **Caddy HTTPS**, deploys on **Debian & Ubuntu** as a rootless **Podman** container (`systemd` Quadlet `.container` on Podman `>= 4.4` or standard `systemd` unit fallback on `< 4.4`, plus `compose.yaml`), and starts with an interactive `./setup.sh` onboarding wizard.

---

## 1. Polymarket V2 Protocol & Architectural Invariants

1. **Official Unified Python SDK (`polymarket-client>=0.24.0,<0.25.0`):**
   - Legacy `py-clob-client` and `py-clob-client-v2` are deprecated. Use Polymarket's official unified SDK **`polymarket-client>=0.24.0,<0.25.0`** (`import polymarket`, exposing `AsyncPublicClient`, `PublicClient`, `AsyncSecureClient`, `SecureClient`), alongside `web3>=7.16.0,<8.0.0`, `eth-account>=0.13.7,<0.14.0`, `fastapi>=0.135.0,<1.0.0`, `orjson>=3.10.0`, and `tenacity>=9.0.0`.
   - **Explicit wallet binding:** `await AsyncSecureClient.create(private_key=..., wallet=holder_address)` MUST receive `wallet=` explicitly (`wallet=None` defaults to a CREATE2 Deposit Wallet `type=3`, NOT EOA `type=0`, and can trigger unexpected deployment). Verify `client.wallet` and `client.wallet_type` against the configured wallet address and expected wallet type before any live operation.
   - **Zero side effects outside live trading:** `paper` mode, `doctor`, `--render-only`, and tests must NEVER instantiate `AsyncSecureClient`, deploy wallets, sign orders/transactions, broadcast, or call `send_order_heartbeat()`.
   - **SDK 0.24.0 data shapes:**
     - `OrderBook.bids` is ascending and `OrderBook.asks` is descending (`best_bid = bids[-1]`, `best_ask = asks[-1]`). Always normalize levels immediately on ingest via `OrderBookSnapshot.from_levels(...)` (sorting bids descending and asks ascending, best-first) so downstream code never hits reversed-index bugs.
     - `Market` objects in `0.24.0` are nested: `m.outcomes` (yes/no), `m.state`, `m.metrics`, `m.prices`, `m.trading.fee_schedule`, `m.resolution`, `m.events`, `m.version`, `m.position_ids`.
2. **3-Route Settlement Table (Persisted on Every Order & Position):**
   Choose the Gamma `version` first, then the market's `neg_risk` flag, and persist `protocol_version` + `settlement_route` on every order and position so holdings survive protocol upgrades:
   | Route | Market | Outcome ID & Balance Type | Trading Contract & EIP-712 Domain | Position Ledger → Merge / Redeem Target |
   |---|---|---|---|---|
   | `v1_standard` | `v1` standard | `clobTokenIds` → `token_id`, `CONDITIONAL` | CTF Exchange V2 (`domain v2`) | Conditional Tokens → `CtfCollateralAdapter` (`redeemPositions`) |
   | `v1_negrisk` | `v1` NegRisk | `clobTokenIds` → `token_id`, `CONDITIONAL` | Neg Risk CTF Exchange (`domain v2`) | Conditional Tokens → `NegRiskCtfCollateralAdapter` (`redeemPositions`) |
   | `v2_exchange_v3` | `v2` standard or NegRisk | `positionIds` → `position_id`, `CONDITIONAL-V2` | `ExchangeV3` (`domain v3`) | `PositionManager` → `Router.redeem` |
3. **Polygon Mainnet (`chain_id = 137`) Collateral, Contracts & Bounded Single-Sender Chain Queue:**
   - **`pUSD` (CLOB V2 settlement collateral, 6 decimals):** `0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB`
   - **`CollateralOnramp` (wraps `USDC.e` ONLY into `pUSD`):** `0x93070a847efEf7F70739046A929D47a521F5B8ee`
   - **`CollateralOfframp` (unwraps `pUSD` → `USDC.e`; verify on-chain before live use):** `0x2957922Eb93258b93368531d39fAcCA3B4dC5854`
   - **`CTF Exchange V2`:** `0xE111180000d2663C0091e4f400237545B87B996B`
   - **`Conditional Tokens (CTF)`:** `0x4D97DCd97eC945f40cF65F87097ACe5EA0476045`
   - **Native Polygon `USDC`:** `0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359`
   - **Bridged `USDC.e`:** `0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174`
   - Track and display all four Polygon balances separately (`pUSD`, `USDC.e`, native `USDC`, and `POL` gas). Display native `USDC` separately from immediately wrappable `USDC.e` and tradable `pUSD`. Outbound profit payouts should unwrap `pUSD → USDC.e` via `CollateralOfframp` (or explicitly state the exact arriving token on the withdrawal review card).
   - **Bounded approvals & single chain sender:** Avoid `setup_trading_approvals()` and `place_*_order()` unlimited auto-approval retries. Use `create_market_order()` / `create_limit_order()` + `post_order()` / `post_orders()` with explicit bounded ERC-20 approvals routed through a single `asyncio.Lock` chain queue + durable `chain_tx_journal` (`UNIQUE(chain_id, signer_address, nonce)`), persisting nonce and signed tx hash BEFORE RPC broadcast.
4. **EOA vs. Proxy / Gnosis Safe / Deposit Wallets:**
   - Model `eoa` (`0`), `poly_proxy` (`1`), `gnosis_safe` (`2`), and `deposit_wallet` (`3`) explicitly. Default to a dedicated bot EOA (`data/wallet.json` or encrypted keystore at mode `0600`, created only during explicit setup; missing or corrupt live key material halts live mode without silent regeneration).
   - Verify account eligibility (wallet allowlist / closed-only mode / geographic check via `https://polymarket.com/api/geoblock`) before live execution; surface eligibility as unverified until supported evidence is available.
   - Use the **funding holder address** (`client.wallet`) for balances, deposit QR, positions, approvals, and redemptions. For unsupported proxy/Safe on-chain operations without a relayer key, surface a manual action notice instead of falling back to the signer EOA.
5. **Safe Paper Default, Persistent Engine State & Human-Confirmed Idempotent Withdrawals:**
   - `TRADING_MODE=paper` is the default. Every financial table (`accounts`, `positions`, `orders`, `ai_decisions`, `scan_runs`, `action_requests`, `withdrawals`, `chain_tx_journal`, `equity_snapshots`, `market_blocks`) is strictly scoped by `mode`. Switching modes closes open `action_requests` and refuses cross-mode confirmations.
   - Persist `engine_state` (`running` | `paused` | `stopped`, plus `reason` and `resumes_at`) in SQLite `runtime_settings` and load it BEFORE any background loop starts so container restarts (`Restart=always`) never undo `Stop` or `Pause`.
   - **Unified withdrawal pipeline:** Dashboard inbox, Wallet tab, and Telegram all share one `withdrawals` record (`pending → sending → sent → confirmed | failed | rejected | expired`), claimed atomically with a single conditional SQL `UPDATE ... WHERE id=? AND mode=? AND status='pending' AND expires_at > ?` checking `rowcount == 1`. Require dashboard password re-entry in live mode, show unshortened 4-char grouped EIP-55 addresses, and restrict Telegram confirmations to known addresses (previously used or `DEFAULT_WITHDRAW_ADDRESS`) in private chat matching both `TELEGRAM_CHAT_ID` and `TELEGRAM_USER_ID`.
6. **Online Caddy HTTPS Security & Zero-Build Quiet-Cockpit Dashboard:**
   - Bind container HTTP strictly to host loopback (`127.0.0.1:${HOST_PORT:-8090}:8080`). Caddy handles TLS, `lb_try_duration 15s` (so Stop survives restarts), and `flush_interval -1` for SSE (`/api/events`). Configure `--forwarded-allow-ips` strictly for the verified proxy peer.
   - `/` and `/static/<build-hash>/*` are public and hold ZERO private data (preserving `SameSite=Strict` cookies on alert deep links from Telegram/email). `/healthz` and `POST /api/auth/login` are public. Every other `/api/*` route requires an authenticated session cookie (`HttpOnly; SameSite=Strict; Path=/; Secure` online) verified with PBKDF2-HMAC-SHA256 (`>= 600,000` iterations, off-loop) + per-IP & per-account rate limiting, and every state-mutating request requires a session-bound `X-CSRF-Token`.
   - Enforce strict CSP including `require-trusted-types-for 'script'`, text-node-only rendering of untrusted headlines/LLM output, `http(s)`-only link validation, `0600` secret file permissions, and automatic log/error redaction of secrets, private keys, and URL tokens.

---

## 2. Target Repository Layout

```text
.
├── AGENTS.md / CLAUDE.md
├── PLAN.md
├── README.md
├── .python-version
├── pyproject.toml
├── uv.lock
├── Containerfile
├── .containerignore
├── .gitignore
├── .env.example
├── setup.sh
├── compose.yaml
├── compose.caddy.yaml
├── deploy/
│   ├── Caddyfile.template
│   ├── polymarket-bot.container.template
│   └── polymarket-bot.service.template
├── src/
│   └── polybot/
│       ├── __init__.py
│       ├── main.py
│       ├── cli.py
│       ├── config.py
│       ├── models.py
│       ├── security.py
│       ├── db.py
│       ├── health.py
│       ├── llm/
│       │   ├── __init__.py
│       │   ├── base.py
│       │   └── providers.py
│       ├── research/
│       │   ├── __init__.py
│       │   ├── base.py
│       │   └── providers.py
│       ├── polymarket/
│       │   ├── __init__.py
│       │   ├── constants.py
│       │   ├── discovery.py
│       │   ├── wallet_chain.py
│       │   └── adapter.py
│       ├── strategy/
│       │   ├── __init__.py
│       │   ├── quant.py
│       │   └── engine.py
│       ├── notify/
│       │   ├── __init__.py
│       │   └── channels.py
│       └── web/
│           ├── __init__.py
│           ├── app.py
│           ├── api.py
│           ├── stream.py
│           └── static/
│               ├── index.html
│               ├── icon.svg
│               ├── css/
│               │   ├── tokens.css
│               │   └── app.css
│               ├── fonts/
│               └── js/
│                   ├── app.js
│                   ├── api.js
│                   ├── stream.js
│                   ├── state.js
│                   ├── clock.js
│                   ├── dom.js
│                   ├── format.js
│                   ├── components/
│                   └── views/
└── tests/
    ├── __init__.py
    ├── conftest.py
    ├── test_foundation.py
    ├── test_quant_and_risk.py
    ├── test_llm_and_research.py
    ├── test_wallet_lifecycle.py
    ├── test_engine_loop.py
    ├── test_web_api_security.py
    └── test_web_static.py
```

---

## 3. Ordered Implementation Steps

### Step 1: Dependencies, Python 3.12 Pin & SDK Verification
1. Pin Python `3.12` in `.python-version` and constrain `pyproject.toml` (`polymarket-client>=0.24.0,<0.25.0`, `web3>=7.16.0,<8.0.0`, `eth-account>=0.13.7,<0.14.0`, `fastapi>=0.135.0,<1.0.0`, `orjson>=3.10.0`, `tenacity>=9.0.0`, unified CLI script `polybot = "polybot.cli:cli_entry"`).
2. Run `uv sync --dev` to generate `uv.lock` and verify installed `polymarket` exports (`AsyncPublicClient`, `AsyncSecureClient.create`, `Market`, `OrderBook`, order/approval/heartbeat methods).

**Done when:** `uv sync --dev` exits 0, `uv.lock` is generated, and SDK 0.24.0 signatures are verified.

### Step 2: Models, Config, Security & SQLite Persistence (Core Foundation)
Implement:
1. `src/polybot/models.py`: Typed enums (`TradingMode`, `EngineStateName`, `WalletType`, `SettlementRoute`, `LLMProviderKind`, `StrategyKind`, `OrderSide`, `OutcomeSide`, `WithdrawalStatus`, `ActionRequestKind`) and Pydantic v2 models (`FeeScheduleModel` with exact non-linear `rate * (p * (1 - p)) ** exponent` taker fee math, `OrderBookSnapshot.from_levels(...)` normalizing reversed CLOB levels and walking L2 depth with `Decimal` arithmetic via `walk_buy_vwap` / `walk_buy_notional` / `walk_sell_vwap`, `MarketCandidate` with 3-route settlement metadata, `ResearchSnippet` / `ResearchBundle`, `WhyBullet` / `ForecastResult`, `KellySizingResult`, `ArbOpportunity`, `PositionRecord`, `OrderRecord`, `DecisionRecord`, `ActionRequestRecord`, `WithdrawalRecord`, `WalletBalances`, `EngineStatus`, `ComponentHealth`, `DoctorReport`).
2. `src/polybot/config.py`: `Settings(BaseSettings)` with `ConfigDict(hide_input_in_errors=True)`, `SecretStr` for every credential/key/webhook, `RedactingLogFilter` + `install_log_redaction(settings)` scrubbing secrets, `0x` 64-hex private keys, bearer tokens, and URL query/path secrets, path helpers (`db_path`, `keystore_path`), and safe masked `to_public_dict()` for `GET /api/settings`.
3. `src/polybot/security.py`: Salted PBKDF2-HMAC-SHA256 (`pbkdf2_sha256$600000$<b64salt>$<b64dk>`) with `verify_password_async` via `asyncio.to_thread`, `SessionManager` (server-tracked + HMAC-signed sessions, rotation on login, idle & absolute TTL, revocation, `HttpOnly; SameSite=Strict` + `Secure` online, session-bound `X-CSRF-Token`), and `LoginRateLimiter` (trusts `X-Forwarded-For` ONLY when immediate ASGI `client.host` is in `FORWARDED_ALLOW_IPS`, plus sliding-window lockout and auth concurrency semaphore).
4. `src/polybot/db.py`: Async SQLite (`aiosqlite`) with `PRAGMA journal_mode=WAL`, `synchronous=FULL`, `foreign_keys=ON`, `busy_timeout=5000`, exclusive `asyncio.Lock` + `BEGIN IMMEDIATE` `write_tx()`, and all 13 mode-scoped tables (`accounts`, `runtime_settings`, `positions`, `orders`, `ai_decisions`, `scan_runs`, `action_requests`, `withdrawals`, `chain_tx_journal`, `equity_snapshots`, `market_blocks`, `event_log`, `processed_telegram_updates`) plus typed repository helpers including atomic `claim_pending_withdrawal()`, `close_open_requests_for_mode_switch()`, `get_engine_state()`/`set_engine_state()`, daily LLM spend/call totals, event/category exposure queries, equity curve downsampling (<= 300 points), and 30-day `event_log` pruning.

**Done when:** `tests/test_foundation.py` passes covering non-linear fee math, reversed-book normalization & L2 walking, PBKDF2/session/CSRF/trusted-proxy rate limiting, secret log redaction, WAL pragmas, persisted engine state, atomic concurrent single-winner withdrawal claims, mode isolation, LLM budget tracking, and `chain_tx_journal` nonce uniqueness.

### Step 3: Multi-Provider AI Brain & Live Research Modules
Implement over `httpx.AsyncClient`:
1. `src/polybot/research/base.py` & `providers.py`:
   - `RssNewsAdapter` (Google News RSS + optional bounded `EXTRA_RSS_FEEDS` via `feedparser`), `SearxngAdapter`, and key-gated `TavilyAdapter`, `ExaAdapter`, `BraveAdapter`.
   - `CompositeResearcher`: Concurrent provider fan-out (`asyncio.gather(..., return_exceptions=True)`), URL/title deduplication, per-source article counts (`source_counts` for health reporting), deterministic `news_hash` computation, 15-minute cache, SSRF-safe scheme/redirect checks.
2. `src/polybot/llm/base.py` & `providers.py`:
   - Bayesian market-prior-anchored superforecaster prompt with numbered research snippets requiring strict JSON output including source-linked bullets (`"why_bullets": [{"text": str, "sources": [int]}]`, dropping invalid source IDs), `key_risks`, and `invalidation_triggers`.
   - Log-odds shrinkage (`LLM_PRIOR_SHRINKAGE`) converting `raw_probability_yes` + market prior into `calibrated_probability_yes`.
   - Native structured JSON output parameters per provider (`OpenAICompatAdapter`, `AnthropicAdapter`, `GeminiAdapter`) + resilient `<think>...</think>` and fenced-JSON fallback parser.
   - `FallbackLLMRouter` with per-call token/cost estimation (`MAX_DAILY_LLM_BUDGET_USD`, `MAX_LLM_CALLS_PER_DAY`) and pre-LLM price-move / `news_hash` trigger gating.

**Done when:** `tests/test_llm_and_research.py` passes with `httpx.MockTransport` covering all 3 providers, fallback routing, `<think>`/fenced parsing, source-ID filtering, log-odds shrinkage, and research deduplication + `news_hash`.

### Step 4: Polymarket Discovery, Polygon Wallet Lifecycle & Paper/Live Adapters
Implement:
1. `src/polybot/polymarket/constants.py`: Polygon RPC fallback list, Chain ID `137`, verified allowlisted contract addresses (`pUSD`, `USDC`, `USDC.e`, `CTF`, `CTF_EXCHANGE_V2`, `NEG_RISK_CTF_EXCHANGE`, `EXCHANGE_V3`, `POSITION_MANAGER`, `ROUTER`, `COLLATERAL_ONRAMP`, `COLLATERAL_OFFRAMP`, adapters), and minimal ABIs.
2. `src/polybot/polymarket/discovery.py`: Market discovery via `AsyncPublicClient` / Gamma API parsing nested `0.24.0` `Market` objects, determining `SettlementRoute` (`v1_standard` | `v1_negrisk` | `v2_exchange_v3`), filtering augmented NegRisk "Other" placeholders, reading `OrderBook` and normalizing through `OrderBookSnapshot.from_levels(...)`, and checking market resolution status + geographic eligibility (`https://polymarket.com/api/geoblock`).
3. `src/polybot/polymarket/wallet_chain.py`:
   - Explicit wallet load/generation (`0600` permissions, `umask 077`, symlink rejection, encrypted keystore or `wallet.json`, zero silent regeneration in live mode).
   - Single-sender `asyncio.Lock` chain queue + `chain_tx_journal` persistence-before-broadcast, `AsyncWeb3` reads (`pUSD`, `USDC.e`, native `USDC`, `POL`), bounded ERC-20 approvals (no unlimited approvals), `USDC.e`-only `CollateralOnramp` wrapping, `CollateralOfframp` unwrapping (`pUSD → USDC.e`), route-aware `merge` and `redeem` (`CtfCollateralAdapter` / `NegRiskCtfCollateralAdapter` / `Router.redeem`), EIP-1559 fee caps (`MAX_FEE_PER_GAS_GWEI`, `MAX_PRIORITY_FEE_GWEI`, `MAX_TX_GAS_POL`), and confirmed outbound ERC-20 transfers.
4. `src/polybot/polymarket/adapter.py`:
   - `PaperPolymarketAdapter`: Uses live market/book data, simulates fills using the exact same `Decimal` L2 book-walk + `FeeScheduleModel` math, never creates `AsyncSecureClient` or signs, simulates `$1.00/share` redemptions and confirmed withdrawals.
   - `LivePolymarketAdapter`: Explicitly passes `wallet=holder_address` to `AsyncSecureClient.create(...)`, verifies `client.wallet` & `client.wallet_type`, uses `create_limit_order()` / `create_market_order()` + `post_order(s)` (never `place_*_order` auto-approvals), supports owned-order cancellation reporting `cancelled` + `not_cancelled`, boot/reconnect reconciliation (`list_open_orders`, `list_account_trades`, `list_positions`), and independent 5s `send_order_heartbeat()` task while live resting orders exist.

**Done when:** `tests/test_wallet_lifecycle.py` passes covering wallet permissions, 3-route resolution/redemption, bounded approvals, `chain_tx_journal` crash safety, USDC.e-only wrap, withdrawal lifecycle, and zero live client side effects in paper mode.

### Step 5: Quant Filters, Arbitrage Scanner, Risk Core & 24/7 Supervisor Engine
Implement:
1. `src/polybot/strategy/quant.py`:
   - `filter_market_quality(...)`: Liquidity, 24h volume, max spread, tradable price bounds, `MIN_HOURS_TO_RESOLUTION` / `MAX_DAYS_TO_RESOLUTION`, and fee-schedule validity.
   - `quote_binary_arbitrage(...)`: Restricted to complementary outcomes of the same single condition/version/ledger (excluding NegRisk "Other" placeholders); walks both books in `Decimal` for equal target shares and requires positive net payout after both depth costs, `FeeScheduleModel` fees, slippage, gas reserve, and `MIN_NET_ARB_EDGE_PER_SHARE`.
   - `compute_fractional_kelly_stake(...)`: Fee- and slippage-adjusted net edge (`MIN_EDGE`), `ANNUAL_CAPITAL_HURDLE_RATE` capital-velocity hurdle, `MIN_CONFIDENCE`, Fractional Kelly clamped by `MAX_TRADE_USD`, `MAX_MARKET_EXPOSURE_USD`, `MAX_EVENT_EXPOSURE_USD`, `MAX_CATEGORY_EXPOSURE_PCT`, `MAX_TOTAL_EXPOSURE_PCT`, and daily loss circuit breaker (`MAX_DAILY_LOSS_USD`, resetting at midnight UTC). Prefers `post_only` maker limit orders for moderate-edge directional entries.
2. `src/polybot/strategy/engine.py`:
   - `BotEngine` loading persisted `engine_state` before starting loops, enforcing state rules (`running` vs `paused` vs `stopped`), and supervising:
     1. **Discovery & AI Forecast Loop (`SCAN_INTERVAL_SECONDS`):** Records `scan_runs` funnel counts & skip reasons, applies pre-LLM price-move/`news_hash` trigger gate and daily LLM caps, saves full `trace_json` on every `ai_decisions` row, executes directional entries or raises mode-scoped `ActionRequest`s.
     2. **Fast Guardian & Arbitrage Loop (`GUARDIAN_INTERVAL_SECONDS`):** Marks positions to `best_bid`, monitors Take-Profit, Stop-Loss, active edge-convergence / thesis-invalidation exits, stale resting limit-order sweeping, and (when enabled) FOK binary arbitrage with bounded unmatched-delta hedge/quarantine (`MAX_UNHEDGED_MS`, `MAX_UNWIND_LOSS_USD`).
     3. **Autonomous Wallet & Redemption Loop (`WALLET_SYNC_INTERVAL_SECONDS`):** Syncs 4 balances, records `equity_snapshots` with `net_flows_usd`, raises `ADD_GAS` if `POL < MIN_POL_GAS`, auto-redeems finalized resolutions, and raises mode-scoped `PROFIT_AVAILABLE` cards when realized profit above `profit_baseline_usd` crosses `PROFIT_PROMPT_THRESHOLD_USD`.
   - Clean SIGTERM shutdown draining SSE, cancelling owned resting orders when `CANCEL_OPEN_ORDERS_ON_SHUTDOWN=true`, and persisting reconciliation state.

**Done when:** `tests/test_quant_and_risk.py` and `tests/test_engine_loop.py` pass (including the 49¢/49¢ fee-losing arb case, event/category exposure caps, Stop surviving restart, and end-to-end paper scan → fill → guardian exit).

### Step 6: Notifications, Health & Bidirectional Telegram Control
Implement:
1. `src/polybot/health.py`: Single source of truth for component health (`connections`, news article counts, AI last-call status, loop freshness, geoblock, approvals, closed-only mode) shared by `GET /api/overview`, `POST /api/mode` go-live checklist, and `polybot doctor`.
2. `src/polybot/notify/channels.py`: `NotificationHub` dispatching to SQLite `action_requests` + SSE `Hub`, optional Telegram bot (strictly checking both `TELEGRAM_CHAT_ID` and `TELEGRAM_USER_ID`, rejecting group chats for money commands, deduplicating via `processed_telegram_updates`, supporting `/status`, `/pause`, `/resume`, `/stop`, `/deposit`, `/withdraw`, `/compound`, with Telegram withdrawal confirmations limited to known addresses), and optional generic webhook (URL redacted in logs).

**Done when:** Outbound alert links (`https://<domain>/#/inbox/<id>`), authorized-only private-chat Telegram commands, replay rejection, and known-address withdrawal enforcement pass unit tests.

### Step 7: Quiet-Cockpit Zero-Build Web Dashboard, FastAPI Server & CLI
Implement:
1. `src/polybot/web/stream.py`: Slice-based SSE `Hub` (`clock`, `engine`, `account`, `inbox`, `positions`, `orders`, `exposure`, `scan`, `decisions`, `wallet`, `health`, `log`) sending full snapshot on connect, changed slices thereafter, `clock` at least every 15s, isolating per-slice query errors in `clock.failed`, and ending cleanly when the session expires/revokes.
2. `src/polybot/web/app.py` & `api.py`:
   - Public routes: `GET /healthz`, `GET /` (zero private data), `/static/<build-hash>/*` (`immutable` 1y cache), `POST /api/auth/login`.
   - Authenticated routes (session cookie + `X-CSRF-Token` on all mutations): `GET /api/auth/me`, `POST /api/auth/logout`, `GET /api/events`, `GET /api/overview`, `POST /api/control/{pause,resume,halt,scan}`, `GET /api/positions/{id}/close-quote`, `POST /api/positions/{id}/close`, `POST /api/positions/{id}/merge`, `DELETE /api/orders/{id}`, `GET /api/decisions`, `GET /api/decisions/{id}`, `GET /api/equity?range=24h|7d|30d|all`, `POST /api/actions/{id}/resolve`, `POST /api/withdrawals`, `POST /api/withdrawals/{id}/{confirm,reject}`, `GET /api/wallet/qr.svg` (`segno` with `light="#fff"`), `GET /api/wallet/transactions`, `GET /api/settings`, `PUT /api/settings`, `POST /api/mode` (server-enforced go-live checklist + password), `POST /api/health/test`, `GET /api/log`.
   - Strict CSP header (`require-trusted-types-for 'script'`, no inline scripts/styles, `no-store` on `/api/*`).
3. `src/polybot/web/static/`: Zero-build native ES modules (`app.js`, `api.js`, `stream.js`, `state.js`, `clock.js`, `dom.js`, `format.js`, `components/*`, `views/*`), self-hosted B612 / B612 Mono `.woff2`, OKLab `light-dark()` tokens (`tokens.css`), 44px+ phone tap targets, 0–100¢ SVG ruler, Decision Inspector (`#/decisions/<id>`), and unshortened 4-char grouped EIP-55 withdrawal review dialog.
4. `src/polybot/cli.py` & `src/polybot/main.py`: Unified `polybot.cli:cli_entry` supporting `serve`, `doctor`, `generate-wallet`, and `hash-password`.

**Done when:** `tests/test_web_api_security.py` and `tests/test_web_static.py` pass (static module import/export integrity, only `api.js` calls `fetch`, zero HTML-string injection, 401/CSRF/rate-limit enforcement, concurrent withdrawal single-winner, Stop surviving restart, SSE full snapshot + slice failure isolation).

### Step 8: Debian/Ubuntu Podman Container, Caddy HTTPS & Interactive `./setup.sh`
Create:
1. `Containerfile`: `docker.io/library/python:3.12-slim`, locked `uv sync --frozen --no-dev`, non-root UID `1000`, `/app/data`, `EXPOSE 8080`, stdlib `HEALTHCHECK` on `http://127.0.0.1:8080/healthz`, `uvicorn` as PID 1 with `--proxy-headers` and `--forwarded-allow-ips`.
2. `compose.yaml` (`127.0.0.1:${HOST_PORT:-8090}:8080`, `./data:/app/data:Z`) and `compose.caddy.yaml`.
3. `deploy/Caddyfile.template` (auto-HTTPS, `lb_try_duration 15s`, `flush_interval -1`, security headers), `deploy/polymarket-bot.container.template` (Quadlet for Podman `>= 4.4`: `DefaultDependencies=false`, `UserNS=keep-id`, `:Z` mounts, `Restart=always`), and `deploy/polymarket-bot.service.template` (standard `systemd` fallback for Debian/Ubuntu hosts with Podman `< 4.4`).
4. `setup.sh` (`chmod +x`): Idempotent Debian/Ubuntu wizard detecting `apt` packages, `podman --version` (`>= 4.4` Quadlet vs `< 4.4` unit), root vs dedicated service user, generating PBKDF2 password hashes (`DASHBOARD_PASSWORD_HASH`), locking `.env` / `data/wallet.json` / `data/session.secret` to `0600`, and supporting `--render-only`.

**Done when:** `bash -n setup.sh` exits 0 and `ENV_FILE=/tmp/polybot-test.env ./setup.sh --render-only` renders clean templates with zero unreplaced `__PLACEHOLDER__` tokens.

### Step 9: End-to-End Verification Gate
Run and confirm every check is green:
1. `uv run ruff check src tests`
2. `uv run pytest -v` (covering foundation, quant/arb/49¢ fee trap, LLM/research, wallet 3-route/nonce crash recovery, engine Stop-across-restart & partial fills, API auth/CSRF/proxy-spoofing/concurrent withdrawals, and static JS/CSP integrity)
3. `bash -n setup.sh`
4. `uv run python -m polybot.cli doctor` and `uv run polybot doctor` (against a temp data dir)
5. `podman build -t localhost/polymarket-bot:latest -f Containerfile .`
6. `podman run --rm localhost/polymarket-bot:latest python -m polybot.cli doctor`
7. Open the rendered dashboard at `390x844` and `1440x900` in dark and light themes with zero console/CSP errors.
