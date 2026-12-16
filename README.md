# polymarket_bot · v0.2.0

A self-hosted web panel for researching Polymarket markets, inspecting AI forecasts and managing trades. **A new installation starts in paper mode with forecasting off.** No wallet, subscription or API key is needed to sign in.

## Install on a Debian or Ubuntu VPS

For HTTPS, point your domain at the server first and allow inbound TCP 80 and 443 in the VPS firewall. Run this on the VPS as root for `/opt/polymarket_bot`, or as a dedicated user for `~/polymarket_bot`. Package installation and host Caddy configuration require root or non-interactive sudo access.

```bash
curl -fsSL https://raw.githubusercontent.com/establishmyass/polymarket_bot/master/install.sh | bash
```

The installer reads from the terminal and asks at most two questions.

1. **HTTPS domain** — Enter a hostname such as `bot.example.com`. Leave it blank for SSH-only access.
2. **Web panel admin password** — Enter a unique password of at least eight characters. Leave it blank to generate a random 20-character password. **Save the generated password when the final summary shows it.** Only the salted PBKDF2-HMAC-SHA256 verifier with 600,000 iterations goes into `.env`.

After the loopback health check returns HTTP 200, open the printed URL and sign in as `admin`. Go to **System → AI Providers**. You can also use **Open AI Setup** on the Desk.

- **HTTPS** uses `https://your-domain`. Setup installs host Caddy through apt when needed, with the official Caddy repository as a second source. It writes the managed site to `/etc/caddy/conf.d/polymarket_bot.caddy`, backs up the main Caddyfile before adding its import, validates all sites, opens the two TCP ports on active UFW and reloads Caddy. If the host package cannot be installed, setup can use `compose.caddy.yaml` when the container engine can bind ports 80 and 443. Verify public DNS and certificate issuance separately.
- **SSH-only** keeps the service on `127.0.0.1:8090`. Run `ssh -N -L 8090:127.0.0.1:8090 user@server` on your computer, then open [the local panel](http://127.0.0.1:8090).
- **Service management** uses a Quadlet for Podman 4.4 or newer when the generator accepts it, with a classic systemd unit for older versions. Rootful deployments give mounted files to a dedicated non-login account. Docker and containerized Caddy use Compose. The service remains `polymarket-bot.service` and the image remains `localhost/polymarket-bot:latest`.

To inspect the script before running it, download it to an empty directory.

```bash
curl -fsSL https://raw.githubusercontent.com/establishmyass/polymarket_bot/master/install.sh -o install.sh
less install.sh
bash install.sh
```

## Connect an AI provider

In **System → AI Providers**, choose the primary model and optionally enable a fallback. Pick a preset or select **Custom model…**. Presets are suggestions. Available models, reasoning levels, usage limits, account eligibility and billing depend on the provider, plan and workspace.

### Plan OAuth

Choose **Plan OAuth** and **Connect with OAuth**. The initial image contains no AI CLI. The server downloads the requested official standalone CLI on demand. Follow the progress in the panel and open the first-party sign-in link. Only authorize requests you started yourself. Never share the sign-in link, device code, redirect URL or token.

| Provider | How to complete sign-in |
| --- | --- |
| [OpenAI Codex](https://developers.openai.com/codex/auth/) | Approve the displayed device code in your ChatGPT account. Enable device authorization in your account or workspace if required. Alternatively use the access token field, which passes the token on stdin to `codex login`. |
| [Google Antigravity](https://antigravity.google/docs/cli) | Sign in with Google and paste the authorization code or callback URL. When signed in, the panel adds models discovered by `agy models`. |
| [Claude Code](https://code.claude.com/docs/en/authentication) | Use the Claude sign-in page and paste its code or matching loopback callback URL. For an operator-managed setup token, use `claude setup-token` on your trusted machine and the setup token field in your own panel. |

**Use only your own authorized account on your own server.** Check the provider's current rules for automated use. [Anthropic's authentication and credential rules](https://code.claude.com/docs/en/legal-and-compliance#authentication-and-credential-use) restrict third-party sign-in, credential collection and routing through other people's plans. Do not offer this as a hosted login or credential relay for other users. Use an API key for product or service integrations.

Sign-in expires after ten minutes. A signed-in status reflects the CLI's local check. Choose **Save & Activate**, then **Test AI** to verify model access with a short structured forecast and see round-trip latency. The test consumes provider usage and counts against the bot's daily quota. It never places an order. **Sign Out** ends the CLI session for both provider slots that use it.

The installed binaries and CLI-managed credentials use `DATA_DIR/home`, mounted at `/app/data/home` in the container. A development host can also provide standalone `codex`, `agy` or `claude` binaries on `PATH`. Account state stays separate from your normal desktop home. The [Codex](https://chatgpt.com/codex/install.sh), [Antigravity](https://antigravity.google/cli/install.sh) and [Claude Code](https://claude.ai/install.sh) installers require outbound HTTPS and disk space. Allow roughly 1–2 GB for all three, depending on the current releases.

Forecasts use private, empty work directories, bounded subprocesses, tool restrictions and Linux [Landlock](https://docs.kernel.org/userspace-api/landlock.html) via [setpriv](https://man7.org/linux/man-pages/man1/setpriv.1.html). The host kernel must support Landlock for these CLI forecasts. The image includes the required user-space tools. Recent Claude Code releases disable OAuth in bare mode, so compatible versions use safe mode with an empty tool set, strict MCP configuration and no session persistence.

### API keys

Choose **API Key** for OpenAI-compatible, Anthropic or Gemini. Enter the model and key. OpenAI-compatible servers also use a base URL. Public servers require HTTPS. To use an explicit loopback or LAN server, enable local access and enter the address reachable from the bot. Inside a container, `127.0.0.1` refers to that container.

Leaving the key field empty keeps a saved credential for the same provider and URL. To change the URL, re-enter the key or select **Clear saved API key**. Changing provider drops the old key. The panel shows only a masked suffix. Select **Save & Activate**, then **Test AI**.

## Configure the bot

Changes take effect in the running process. The dashboard refreshes the affected data through server-sent events.

- **System → Research** controls RSS news, extra feed URLs, SearXNG, Tavily, Exa and Brave.
- **System → Notifications** accepts the Telegram bot token, numeric chat and sender IDs, and a webhook URL. Telegram withdrawals stay disabled by default. When enabled, confirmations require an authorized private chat and a known destination.
- **Wallet → Create wallet** creates a local encrypted keystore and passphrase file. Setup refuses to replace an existing wallet. **System → Wallet** manages the default withdrawal destination, funding holder, verified EOA and approval permissions. Change custody settings in paper mode.
- **System → Risk Guardrails & Strategy** controls exposure, Kelly sizing, daily loss, AI budget and call limits, exit rules, gas limits, and loop intervals. Starting paper cash is editable before the first order or withdrawal. For the optional per-outcome cap and daily loss fraction, zero disables the extra cap. When both daily limits apply, the lower dollar value wins.
- **System → Trading mode** requires the dashboard password and readiness checks to activate live trading. Saving credentials, connecting or disconnecting a plan, and relaxing risk limits in live mode also require password confirmation.

### Storage and upgrades

**Back up `.env` and the entire private `data/` directory together.** Stop the service or use a consistent SQLite backup. Store backups encrypted and off the VPS. Anyone holding both `wallet.json` and `wallet.password` can spend from that wallet.

The panel stores settings and write-only credentials, including an optional Claude setup token, as AES-GCM records in SQLite `runtime_secrets`. The encryption key is derived with HKDF-SHA256 from `SESSION_SECRET` or `data/session.secret`. Losing or replacing this secret prevents access to saved settings. Native CLI session files are managed by each CLI under the private `home/` directory. Protect that directory as carefully as the wallet. Existing [.env defaults](.env.example) remain available until overridden in the panel. Remove legacy plaintext credentials from `.env` after migrating them.

To update or recover an interrupted v0.1.1 installation, rerun the one-liner as the same user. It verifies the origin, fetches `master` and resets the application checkout to `origin/master`. **Save local source edits first. The reset discards tracked changes and can replace conflicting untracked source files.** Existing `data/`, deployment settings and valid login hashes are retained. A missing or invalid verifier triggers password setup. Use `./setup.sh --reconfigure` in the checkout to change the domain or reset a forgotten password. The one-liner also accepts `bash -s -- --reconfigure`.

For unattended installs, supply `CADDY_DOMAIN` or leave it empty for SSH-only access. Set `INSTALL_DIR` or `HOST_PORT` to override deployment defaults. Supply `DASHBOARD_PASSWORD_HASH` or `DASHBOARD_PASSWORD` through a protected process environment, or capture the one-time generated password in a private terminal. Avoid public CI logs.

```bash
export CADDY_DOMAIN=bot.example.com
curl -fsSL https://raw.githubusercontent.com/establishmyass/polymarket_bot/master/install.sh | bash -s -- --non-interactive
```

## Before enabling live trading

**Live trading risks real funds.** Paper mode uses real market data and simulated balances. Verify regional and account eligibility from the deployment host, the funding holder, independent EOA allowlisting, gas, allowances and reconciliation. The dashboard only shows funding instructions after the live holder has been verified. Keep automatic approvals disabled until you understand their scope. Automatic wrapping can settle even if an order later fails. Reconcile uncertain broadcasts before retrying.

Pause and Stop persist across restarts. Stop attempts to cancel the bot's orders. Check any orders the exchange could not cancel. A restart with `TRADING_MODE=paper` returns to paper. A saved paper state still requires explicit live activation if the environment says `live`.

## Local development and diagnostics

Use Python 3.12 and [uv](https://docs.astral.sh/uv/) for a local paper session.

```bash
git clone https://github.com/establishmyass/polymarket_bot.git
cd polymarket_bot
uv sync --locked --dev
export HOST=127.0.0.1 PORT=8090 CADDY_MODE=local DATA_DIR=./data TRADING_MODE=paper
export DASHBOARD_PASSWORD_HASH="$(uv run polybot hash-password)"
uv run polybot doctor --offline
uv run polybot run
```

The CLI also provides `polybot init-wallet` and `polybot render-deploy`. Run `podman exec polymarket-bot polybot doctor` on a running service for read-only deployment checks. A standalone doctor run reports environment defaults. Use **System** for the running panel's saved provider and connection status.

```bash
bash -n install.sh && bash -n setup.sh
shellcheck install.sh setup.sh
uv run ruff check src tests
uv run pytest -v
podman build --format docker -t localhost/polymarket-bot:latest -f Containerfile .
podman run --rm localhost/polymarket-bot:latest polybot doctor
```
