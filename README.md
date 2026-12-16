# polymarket_bot · v0.3.0

A self-hosted web panel and autonomous trading engine for researching Polymarket markets, running a 3-role AI superforecaster panel, executing maker-first strategies on Polymarket V2, and gating real-money deployment behind a statistically verified Shadow → `$100` Live Canary promotion gate. **A new installation starts in paper mode with forecasting off.** No wallet, subscription, or API key is needed to sign in.

## Install on a Debian or Ubuntu VPS

For HTTPS, point your domain at the server first and allow inbound TCP 80 and 443 in the VPS firewall. Run this on the VPS as root for `/opt/polymarket_bot`, or as a dedicated user for `~/polymarket_bot`. Package installation and host Caddy configuration require root or non-interactive sudo access.

```bash
curl -fsSL https://raw.githubusercontent.com/establishmyass/polymarket_bot/master/install.sh | bash
```

The installer reads from the terminal and asks at most two questions:

1. **HTTPS domain** — Enter a hostname such as `bot.example.com`. Leave it blank for SSH-only access.
2. **Web panel admin password** — Enter a unique password of at least eight characters. Leave it blank to generate a random 20-character password. **Save the generated password when the final summary shows it.** Only the salted PBKDF2-HMAC-SHA256 verifier with 600,000 iterations goes into `.env`.

After the loopback health check returns HTTP 200, open the printed URL and sign in as `admin`. Go to **System → AI Providers** (or use **Open AI Setup** on the Desk).

- **HTTPS** uses `https://your-domain`. Setup installs host Caddy through apt when needed, with the official Caddy repository as a second source. It writes the managed site to `/etc/caddy/conf.d/polymarket_bot.caddy`, backs up the main Caddyfile before adding its import, validates all sites, opens TCP 80 and 443 on active UFW, and reloads Caddy. If the host package cannot be installed, setup can use `compose.caddy.yaml` when the container engine can bind ports 80 and 443.
- **SSH-only** keeps the service on `127.0.0.1:8090`. Run `ssh -N -L 8090:127.0.0.1:8090 user@server` on your computer, then open [the local panel](http://127.0.0.1:8090).
- **Service management** uses a Quadlet for Podman 4.4 or newer when the generator accepts it, with a classic systemd unit for older versions. Rootful deployments give mounted files to a dedicated non-login account. Docker and containerized Caddy use Compose. The service remains `polymarket-bot.service` and the image remains `localhost/polymarket-bot:latest`.

To inspect the script before running it, download it to an empty directory:

```bash
curl -fsSL https://raw.githubusercontent.com/establishmyass/polymarket_bot/master/install.sh -o install.sh
less install.sh
bash install.sh
```

## Polymarket V2 Account Wizard & Universal Bridge

Open **Wallet → Trading account** to connect a Polymarket V2 account without exposing your main wallet's withdrawal rights.

### Connection modes

| Mode | Custody & Capabilities | Gas |
| --- | --- | --- |
| **Deposit Wallet + Session Key** (`session_key`, recommended) | Server generates an encrypted, **CLOB-only Session Signer**. It can trade and cancel orders. It cannot withdraw, merge or redeem. The owner must verify scope and expiry through the owner registry. | No POL needed |
| **Relayer Account** (`relayer_account`) | Deposit Wallet with owner key + `RelayerApiKey` for gas-sponsored orders, merges, redemptions, and withdrawals. | Gas-sponsored (no POL needed) |
| **Builder Bot** (`builder_bot`) | Dedicated bot Deposit Wallet provisioned with `BuilderApiKey` (`key`, `secret`, `passphrase`) and optional `builder_code`. | Gas-sponsored (no POL needed) |
| **Legacy Smart Wallet** (`legacy_smart_wallet`) | Existing Polymarket `POLY_PROXY` or `GNOSIS_SAFE` smart wallet (gas-sponsored when paired with relayer or builder credentials). | Gas-sponsored when configured |
| **Allowlisted EOA** (`allowlisted_eoa`) | Direct externally owned Polygon wallet requiring independent allowlist verification (`POLYMARKET_VERIFIED_EOA`) and Polygon `POL` for gas. | Direct `POL` gas required |
| **Observe Only** (`observe`) | Read-only discovery, shadow forecasting, and replay without signing or trading credentials. | None |

> **Never send funds to the Session Signer address.** Always fund only the verified **Deposit Wallet holder address**. Pre-live deposit QR codes and Universal Bridge instructions unlock only after the engine verifies the holder identity on-chain/via the session registry.

Save the holder and owner addresses, then choose **Verify existing grant**. Use only a trusted server and a secure connection. The server uses the temporary owner key in memory to query the owner registry. Creating a new grant requires matching Relayer or Builder credentials. SDK 0.24 sets a fixed 4,315-hour term. Reverify any grant recorded by a prerelease build. For a Relayer account, save the account and choose **Verify holder** to check the deployment without signing.

**Approvals are off by default.** Enabling trading approvals permits the maximum pUSD allowance for the approved exchange or adapter. Collateral conversions use amount-limited allowances. Operator approval covers every position on the selected ledger. Session signers cannot grant approvals. Perpetuals permissions require a separate opt-in.

### Universal Bridge funding & Geoblock jurisdiction rules

- **Universal Bridge** (**Wallet → Fund via Universal Bridge**): Queries Polymarket's Universal Bridge (`bridge.polymarket.com`) for supported multi-chain assets (EVM, Solana, Bitcoin, Tron) and generates verified deposit routes that deliver `pUSD` solely to the verified holder address (Polygon `pUSD` and `USDC.e` deposit directly to the holder with no bridge hop).
- **Geoblock classification**: The engine classifies the deployment host's IP against Polymarket's jurisdiction rules:
  - **API Unrestricted**: Full trading and order placement permitted.
  - **Frontend Close-Only / API Open** (e.g. `NL`, `IE`, `JP`, `KR`, `MT`): `polymarket.com` frontend is close-only, while the CLOB API remains open for orders.
  - **Close-Only** (e.g. `US`, `GB`, `DE`, `FR`, `CA-ON`): New `BUY` orders are blocked; position exits remain permitted.
  - **Fully Blocked** (sanctioned jurisdictions): All trading operations are blocked.

## 3-Role AI Superforecaster Panel

In **System → AI Providers**, configure up to three independent model slots (**Primary — Blind Forecaster**, **Secondary — Rule Lawyer & Skeptic**, and **Tertiary — Disagreement Supervisor**). Each slot supports either **API Key** (`openai_compat`, `anthropic`, `gemini`) or **Plan OAuth** (`codex_oauth`, `antigravity_oauth`, `claude_oauth`).

- **Blind Superforecaster**: Estimates `P(YES)` from timestamped news and base rates **blinded to the current market price** to prevent anchoring bias, with structured numeric/citation/plausibility validation and strict `SKIP` abstention codes.
- **Rule Lawyer & Skeptic**: Audits the compiled resolution rules, UMA oracle clarifications, dispute hazard, and edge cases; can veto ambiguous or dispute-prone markets.
- **Disagreement Supervisor**: Runs automatically when forecaster disagreement exceeds threshold, reconciling conflicting evidence before extremizing and blending the ensemble probability with the market prior (`market_blend_weight_ai`).

### Plan OAuth

Choose **Plan OAuth** and **Connect with OAuth**. The base container image contains no AI CLI; the server installs the requested official standalone CLI into `DATA_DIR/home` on demand.

| Provider | How to complete sign-in |
| --- | --- |
| [OpenAI Codex](https://developers.openai.com/codex/auth/) | Approve the displayed device code in your ChatGPT account (or pass an access token on stdin to `codex login`). |
| [Google Antigravity](https://antigravity.google/docs/cli) | Sign in with Google and paste the authorization code or callback URL; models are discovered via `agy models`. |
| [Claude Code](https://code.claude.com/docs/en/authentication) | Complete the Claude sign-in flow and paste its code/callback URL, or use `claude setup-token` on your trusted machine. |

**Use only your own authorized account on your own server** and follow each provider's automation and credential rules. CLI forecasts run in private empty work directories with tool restrictions and Linux Landlock confinement via `setpriv`.

### API keys

Choose **API Key** for OpenAI-compatible, Anthropic, or Gemini endpoints. Public OpenAI-compatible servers require HTTPS; enable local access for explicit loopback/LAN servers. Keys are stored write-only and encrypted; only a masked suffix is displayed.

## Tier-1 Maker, Rule, Ladder & Endgame Strategy Engine

- **Deterministic Rule Compiler & Hazard Guards**: Compiles Polymarket market descriptions, clarifications, and UMA oracle states (`proposed`, `challenged`, `disputed`, `arbitration`) into a versioned `rules_hash` persisted in `market_rule_versions`. Automatically cancels resting entry quotes and blocks entries if rules mutate or an oracle dispute opens.
- **Zero-Fee & Maker-First Execution**: Prioritizes `post_only` GTC maker quotes (and zero-fee markets) using real-time NEX `(epoch, seq)` WebSocket orderbook streams, maker reward scoring (`order_markouts.is_scoring`), and jump/rule cancel reflexes.
- **Structural & Endgame Scanners**: Scans high-certainty endgame "data bonds" (near-resolution verified outcomes) and cross-market NegRisk / barrier implication ladders.
- **UTC Flow-Adjusted Daily NAV Stop**: Tracks daily equity checkpoints in `nav_checkpoints` across UTC midnight so carried-position losses trip the daily loss or drawdown circuit breaker and immediately cancel resting entry orders.
- **Decision Inspector**: Inspect every decision's compiled rule snapshot, per-role ensemble votes, probability waterfall (`mid → extremized → blended → quote`), abstention/veto flags, fees, slippage, and linked orders/positions.

## Four Trading Modes & Mandatory Shadow → `$100` Canary Promotion Gate

| Mode | Funds | Purpose |
| --- | --- | --- |
| **Paper** (`paper`) | Simulated | Offline/sandbox testing with L2 orderbook simulation and editable starting cash. |
| **Shadow** (`shadow`) | Simulated (zero signing) | Live market discovery, NEX streams, strict queue-fill simulation, 10s/60s/300s adverse-selection markouts, and automated `/v2/resolutions` labeling. |
| **$100 Canary** (`canary`) | Real funds (capped) | Hard-capped real-money rollout: `$100` max bankroll, `$5` max order risk, `1` working position/order, `$2` daily loss stop, `$5` peak drawdown halt. |
| **Live** (`live`) | Real funds | Full real-money trading, unlocked only after completing positive `$100` Canary cycles. |

By default (`ENFORCE_SHADOW_PROMOTION_GATE=true`), real-money trading is blocked until the Shadow record passes a cluster/day-bootstrapped statistical proof in **System → Shadow → Canary Promotion Gate**:

1. Minimum resolved event clusters (`PROMOTION_MIN_RESOLVED_CLUSTERS`, default `30`) and shadow days (`PROMOTION_MIN_SHADOW_DAYS`, default `7`).
2. Paired Brier loss difference `ΔBS = BS_model − BS_market` has its one-sided **95% upper confidence bound strictly below `0`** (`paired_brier_upper_95 < 0`, proving statistically significant Brier Skill over market price).
3. Cost-adjusted Shadow net PnL after fees and LLM inference costs is strictly positive (`> $0`).
4. Verified green `AccountReadiness` (valid region, non-closed-only account, verified active session grant or owner sponsorship).

Only the deployment environment can disable the statistical gate. Account readiness and hard Canary caps still apply. A restart never escalates risk above `TRADING_MODE` in `.env`, and Pause/Stop states persist across restarts. Switch back to simulation in the console so the bot cancels working orders first. If an interrupted shutdown leaves an order outstanding, restart in its original real-money mode with Stop persisted to reconcile it before downgrading.

## Storage, Backups, and Upgrades

**Back up `.env` and the entire private `data/` directory together.** Stop the service or use a consistent SQLite backup. Store backups encrypted and off the VPS.

Runtime overrides and write-only credentials (`session_private_key`, `relayer_api_key`, `builder_api_*`, LLM API keys, OAuth setup tokens) are stored as AES-GCM records in SQLite `runtime_secrets`, keyed via HKDF-SHA256 from `SESSION_SECRET` or `data/session.secret`.

To update an existing installation, rerun the one-liner as the same user (existing `data/`, `.env`, and password hashes are preserved). Use `./setup.sh --reconfigure` to change the domain or reset the dashboard password.

For unattended installs:

```bash
export CADDY_DOMAIN=bot.example.com
curl -fsSL https://raw.githubusercontent.com/establishmyass/polymarket_bot/master/install.sh | bash -s -- --non-interactive
```

## CLI & Local Development

Use Python 3.12 and [uv](https://docs.astral.sh/uv/):

```bash
git clone https://github.com/establishmyass/polymarket_bot.git
cd polymarket_bot
uv sync --locked --dev
export HOST=127.0.0.1 PORT=8090 CADDY_MODE=local DATA_DIR=./data TRADING_MODE=paper
export DASHBOARD_PASSWORD_HASH="$(uv run polybot hash-password)"
uv run polybot doctor --offline
uv run polybot run
```

Available CLI subcommands (none sign transactions or place live orders):

- `polybot run` — serve the web console and trading engine.
- `polybot doctor [--offline] [--json]` — read-only configuration, SQLite WAL, static asset, AI/news, and network checks.
- `polybot init-session-signer` — generate the encrypted CLOB-only session signer in `DATA_DIR` and print only its public checksummed address.
- `polybot account-status [--offline] [--json]` — inspect connection mode, capabilities (`BUY`/`SELL`/`MERGE`/`REDEEM`/`WITHDRAW`/`GAS SPONSORED`), session grant, and region status.
- `polybot evaluate [--json] [--require-canary-eligible]` (alias: `polybot replay`) — run deterministic Shadow replay and print the `PromotionGateReport`.
- `polybot init-wallet` — create an encrypted legacy/owner wallet keystore (never prints private keys).
- `polybot hash-password` / `polybot render-deploy` — generate password verifier hashes and render Caddy/systemd deployment files.

### Verification commands

```bash
bash -n install.sh && bash -n setup.sh
shellcheck install.sh setup.sh
uv run ruff check src tests
uv run pytest -v
podman build --format docker -t localhost/polymarket-bot:latest -f Containerfile .
podman run --rm localhost/polymarket-bot:latest python -m polybot.cli doctor
```
