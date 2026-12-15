# polymarket_bot

Watch Polymarket order books, research markets, review forecasts and manage trades from a browser. **Paper trading is the default.** You can start without a funded wallet or an AI key.

## Install on Debian or Ubuntu

Run on the machine that will host the dashboard, as the user who will run the bot.

```bash
curl -fsSL https://raw.githubusercontent.com/establishmyass/polymarket_bot/master/install.sh | bash
```

To inspect the installer first, run this from an empty directory. It downloads the current `master` branch and runs `setup.sh` from that checkout.

```bash
curl -fsSL https://raw.githubusercontent.com/establishmyass/polymarket_bot/master/install.sh -o install.sh && less install.sh && bash install.sh
```

The installer offers to install missing packages with `apt-get`. A non-root user needs `sudo` for package installation and host Caddy. The default directory is `~/polymarket_bot` or `/opt/polymarket_bot` as root. The wizard configures access, AI, trading and optional Telegram alerts, builds the image and asks for a dashboard password of at least eight characters. It checks `/healthz` on loopback and prints the dashboard URL.

- **Local or SSH** — Leave the domain blank and accept port `8090` for local access. On a remote machine, run `ssh -N -L 8090:127.0.0.1:8090 user@server` on your computer, then open [the dashboard](http://127.0.0.1:8090). Substitute your chosen port in both places.
- **Domain with HTTPS** — Point DNS at the server and open TCP ports 80 and 443. Enter a hostname such as `bot.example.com`. Host mode offers to install [official Caddy packages](https://caddyserver.com/docs/install#debian-ubuntu-raspbian), validates the site and imports `/etc/caddy/polymarket_bot.caddy` into `/etc/caddy/Caddyfile`. Container mode runs `compose.caddy.yaml` and requires permission to bind ports 80 and 443. Use host mode for rootless users without that permission. Verify HTTPS separately after DNS and certificate issuance.

Podman uses a systemd Quadlet when supported, with a classic unit fallback. Rootful installs use a dedicated non-login `polybot` account for mounted secrets. Docker requires the Compose plugin. Docker and containerized Caddy use Compose. The existing image `localhost/polymarket-bot:latest`, container `polymarket-bot` and unit `polymarket-bot.service` keep their names across upgrades.

### Update or automate

Back up `.env`, your encrypted wallet and `data/polybot.sqlite3` first. Use SQLite's online backup while the bot is running. Rerun the installer as the same user and select the existing directory. It updates a clean `master` checkout with `git pull --ff-only`, keeps `data/` and uses existing settings as defaults. Run `./setup.sh` in that directory to reconfigure without updating Git.

For automation, supply `DASHBOARD_PASSWORD_HASH` from a secret store on first install. Alternatively supply `DASHBOARD_PASSWORD` through the process environment for hashing. Never put a password on the command line. Run the following after exporting the credential. `NONINTERACTIVE=1` also works with `bash install.sh`. Package installation requires root or passwordless sudo in this mode.

```bash
export INSTALL_DIR="$HOME/polymarket_bot" CADDY_MODE=local HOST_PORT=8090 TRADING_MODE=paper
curl -fsSL https://raw.githubusercontent.com/establishmyass/polymarket_bot/master/install.sh | bash -s -- --non-interactive
```

## Manual quickstart

To install from source on a supported server, clone the repository and run `./setup.sh`. For a local paper session without containers, use Python 3.12 and [uv](https://docs.astral.sh/uv/). These commands assume a fresh checkout.

```bash
git clone https://github.com/establishmyass/polymarket_bot.git
cd polymarket_bot
uv sync --locked --dev
export HOST=127.0.0.1 PORT=8090 CADDY_MODE=local DATA_DIR=./data TRADING_MODE=paper
export DASHBOARD_PASSWORD_HASH="$(uv run polybot hash-password)"
uv run polybot doctor --offline
uv run polybot run
```

Open [127.0.0.1:8090](http://127.0.0.1:8090) and sign in as `admin`. The exports last for the shell session. For persistent settings, copy `.env.example` to `.env`, run `chmod 600 .env` and set the same values there. Keep the full password hash in single quotes to preserve dollar signs. The example's `HOST=0.0.0.0` and `DATA_DIR=/app/data` are for containers.

## Features and architecture

- **Market research** combines Polymarket data, RSS and optional SearXNG, Tavily, Exa or Brave search. OpenAI-compatible, Anthropic and Gemini providers support source-linked forecasts, fallback routing and daily usage limits. A cloud model needs a valid key to produce forecasts.
- **Trading** evaluates order-book depth, fees, liquidity, spread, exposure and daily loss limits. The engine supports directional trades, binary arbitrage on complementary outcomes, and exit monitoring. Paper fills use live market data and simulated balances.
- **Dashboard** uses FastAPI, native JavaScript modules and server-sent events. Inspect decisions, orders, positions, balances, alerts and health. SQLite stores mode-specific financial records and preserves Pause and Stop across restarts. Stop attempts to cancel owned orders. Check for any orders it could not cancel.
- **Wallet** tracks Polygon pUSD, USDC.e, native USDC and POL separately. Transfers require review and confirmation. Check the full destination and arriving token. Telegram withdrawal confirmation is disabled by default and restricted to known addresses in an authorized private chat.

## Configuration

See [the configuration template](.env.example) for all settings. Automated installs accept the wizard fields below as environment variables. Edit other settings in `.env`, then rerun setup.

| Setting | Purpose |
| --- | --- |
| `CADDY_MODE`, `CADDY_DOMAIN`, `HOST_PORT` | `local`, `host` or `container`. HTTPS modes require a domain. The loopback port defaults to `8090`. Setup derives `PUBLIC_ORIGIN` and the trusted proxy peer. |
| `DASHBOARD_USERNAME`, `DASHBOARD_PASSWORD_HASH` | Username defaults to `admin`. The wizard stores a salted PBKDF2-HMAC-SHA256 verifier with 600,000 iterations. |
| `TRADING_MODE`, `PAPER_STARTING_BALANCE_USD` | `paper` with a starting balance of `1000` USD. Existing balances persist. |
| `LLM_PROVIDER` | `openai_compat`, `anthropic` or `gemini`. |
| `LLM_MODEL`, `LLM_BASE_URL`, `LLM_API_KEY` | OpenAI-compatible model, HTTP(S) endpoint and optional key. |
| `ANTHROPIC_MODEL`, `ANTHROPIC_API_KEY`, `GEMINI_MODEL`, `GEMINI_API_KEY` | Native provider model and key. |
| `DEFAULT_WITHDRAW_ADDRESS` | Optional suggested Polygon address, `0x` followed by 40 hexadecimal digits. |
| `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `TELEGRAM_USER_ID` | Optional alerts. Supply both numeric IDs with the token. |

## Before enabling live trading

**Live mode risks real funds.** Paper mode never signs orders or chain transactions. Check the active mode in the dashboard after every restart. A saved paper state requires explicit activation even if the environment says `live`.

Verify regional and account eligibility from the deployment host. Configure a dedicated encrypted wallet, its password file and the funding holder. An EOA also requires an independently verified `POLYMARKET_VERIFIED_EOA`. Check balances, allowances and reconciled orders before activation. Keep automatic approvals disabled until you understand their scope. Automatic wrapping uses USDC.e only and can settle even if a later order fails. Reconcile uncertain broadcasts before retrying.

Keep `.env`, wallet files and session secrets private (mode `0600`). Only expose the dashboard via the SSH tunnel or HTTPS. The dashboard uses signed sessions, CSRF protection and login throttling. Trust forwarded headers only from the measured proxy peer. Use a strong unique password and keep backups encrypted.

## CLI and checks

Run `uv run polybot --help` in the checkout. For a running container, use `podman exec polymarket-bot polybot doctor` or the Docker equivalent.

| Command | Purpose |
| --- | --- |
| `polybot run` or `polybot serve` | Start the engine and dashboard. |
| `polybot doctor [--offline] [--json]` | Check configuration, file permissions and connectivity without signing or trading. |
| `polybot hash-password` | Prompt twice and print a password verifier. |
| `polybot init-wallet` | Explicitly create a local encrypted keystore and passphrase file. Back up both securely. |
| `polybot render-deploy` or `./setup.sh --render-only` | Render templates from `.env` into `deploy/rendered/` without starting services. |

```bash
uv run ruff check src tests
uv run pytest -v
shellcheck install.sh setup.sh
podman build --format docker -t localhost/polymarket-bot:latest -f Containerfile .
podman run --rm localhost/polymarket-bot:latest python -m polybot.cli doctor
```
