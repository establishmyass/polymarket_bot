#!/usr/bin/env bash
# polymarket_bot setup for Debian and Ubuntu (https://github.com/establishmyass/polymarket_bot).
#
#   ./setup.sh                 write .env, hash the dashboard password, build the image,
#                              install a systemd unit (Quadlet on Podman >= 4.4) and start it
#   ./setup.sh --render-only   only render deploy/rendered/ from an existing .env
#   ./setup.sh --non-interactive   use deployment defaults without a terminal
#   ./setup.sh --reconfigure   replace domain and admin password
#
# Environment: ENV_FILE (default .env), RENDER_DIR (default deploy/rendered),
# IMAGE (default localhost/polymarket-bot:latest).
set -euo pipefail

cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"
umask 077
ENV_FILE=${ENV_FILE:-.env}
RENDER_DIR=${RENDER_DIR:-deploy/rendered}
IMAGE=${IMAGE:-localhost/polymarket-bot:latest}
ENGINE=""
PODMAN_VERSION=""
QUADLET=0
SYSTEMCTL=(systemctl)
((EUID == 0)) || SYSTEMCTL+=(--user)
NONINTERACTIVE=${NONINTERACTIVE:-0}
RECONFIGURE=0
GENERATED_PASSWORD=""

say() { printf '%s\n' "$*"; }
die() {
	printf 'setup.sh: %s\n' "$*" >&2
	exit 1
}
as_root() {
	if ((EUID == 0)); then "$@"; else sudo -n "$@"; fi
}
version_ge() { [[ $(printf '%s\n%s\n' "$2" "$1" | sort -V | head -n 1) == "$2" ]]; }

# Read KEY from the env file without running it: values may hold $ and quotes.
env_get() {
	local line
	line=$(grep -E "^[[:space:]]*(export[[:space:]]+)?$1[[:space:]]*=" "$ENV_FILE" 2>/dev/null | tail -n 1) || true
	line=${line#*=}
	line=${line#"${line%%[![:space:]]*}"}
	case $line in
	\'*) line=${line#\'} && line=${line%%\'*} ;;
	\"*) line=${line#\"} && line=${line%%\"*} ;;
	*) line=${line%%[[:space:]]#*} && line=${line%"${line##*[![:space:]]}"} ;;
	esac
	printf '%s' "$line"
}

# Set KEY=VALUE in place (or append it); "quote" wraps the value in single quotes.
env_set() {
	local value=$2 tmp
	[[ $(env_get "$1") != "$value" ]] || return 0
	[[ $value != *[[:cntrl:]]* && $value != *"'"* && $value != *\\* && $value != *"\${"* ]] ||
		die "Unsupported characters in $1."
	[[ ${3:-} == quote ]] && value="'$value'"
	tmp=$(mktemp "$ENV_FILE.XXXXXX")
	K=$1 V=$value awk 'BEGIN { k = ENVIRON["K"]; v = ENVIRON["V"] }
		$0 ~ "^[[:space:]]*(export[[:space:]]+)?" k "[[:space:]]*=" { if (!done) print k "=" v; done = 1; next }
		{ print }
		END { if (!done) print k "=" v }' "$ENV_FILE" >"$tmp"
	chmod 600 "$tmp"
	mv "$tmp" "$ENV_FILE"
}

validate_port() {
	if [[ ! $1 =~ ^[1-9][0-9]{0,4}$ ]] || ((10#$1 > 65535)); then
		die "${2:-HOST_PORT} must be a port number from 1 to 65535"
	fi
}

validate_hostname() {
	local label='[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?'
	[[ ${#1} -le 253 && $1 =~ ^($label\.)*$label$ ]]
}

validate_domain() {
	if ! validate_hostname "$1" || [[ ! $1 =~ \.[A-Za-z][A-Za-z0-9-]*$ ]]; then
		die "CADDY_DOMAIN must be a host name such as bot.example.com"
	fi
}

# Same values as `polybot render-deploy` (src/polybot/cli.py), so both give identical files.
render() {
	[[ -f $ENV_FILE && ! -L $ENV_FILE ]] || die "Expected a regular environment file at $ENV_FILE"
	local port domain mode env_abs upstream wanted podman_bin src text
	port=$(env_get HOST_PORT)
	port=${port:-8090}
	domain=$(env_get CADDY_DOMAIN)
	domain=${domain:-localhost}
	mode=$(env_get CADDY_MODE)
	mode=${mode:-host}
	validate_port "$port"
	[[ $domain == localhost ]] || validate_domain "$domain"
	case ${mode,,} in host | local | container) ;; *) die "Invalid CADDY_MODE" ;; esac
	[[ $IMAGE =~ ^[A-Za-z0-9][A-Za-z0-9._/:@-]*$ ]] || die "IMAGE '$IMAGE' is not an image name"
	env_abs=$(readlink -f "$ENV_FILE")
	[[ $env_abs =~ ^/[A-Za-z0-9._/+-]*$ ]] || die "$env_abs has characters systemd can't take (spaces, quotes, \$ or %); move it"
	if [[ ${mode,,} == container ]]; then upstream=10.89.77.10:8080; else upstream=127.0.0.1:$port; fi
	wanted=default.target
	((EUID == 0)) && wanted=multi-user.target
	podman_bin=$(command -v podman || echo /usr/bin/podman)
	[[ $podman_bin =~ ^/[A-Za-z0-9._/+-]+$ ]] || die "Unsafe Podman executable path"
	[[ ! -L $RENDER_DIR && ! -L $RENDER_DIR/.gitignore ]] || die "Refusing a linked output path"
	mkdir -p "$RENDER_DIR"
	printf '*\n' >"$RENDER_DIR/.gitignore"
	for src in Caddyfile polymarket-bot.container polymarket-bot.service; do
		[[ ! -L $RENDER_DIR/$src ]] || die "Refusing to overwrite a link in $RENDER_DIR"
		text=$(<"deploy/$src.template")
		text=${text//__CADDY_DOMAIN__/"$domain"}
		text=${text//__UPSTREAM__/"$upstream"}
		text=${text//__HOST_PORT__/"$port"}
		text=${text//__IMAGE__/"$IMAGE"}
		text=${text//__ENV_FILE__/"$env_abs"}
		text=${text//__DATA_DIR__/"$(dirname "$env_abs")/data"}
		text=${text//__WANTED_BY__/"$wanted"}
		text=${text//__PODMAN__/"$podman_bin"}
		if ((EUID == 0)); then
			# UserNS=keep-id / --userns keep-id is rootless-only in Podman; omit for rootful units.
			text=$(printf '%s\n' "$text" | grep -Ev '^[[:space:]]*(UserNS=keep-id|--userns keep-id)')
		fi
		[[ $text =~ __[A-Z][A-Z0-9_]*__ ]] && die "$src still has ${BASH_REMATCH[0]}"
		printf '%s\n' "$text" >"$RENDER_DIR/$src"
		chmod 644 "$RENDER_DIR/$src"
	done
}

check_os() {
	[[ -r /etc/os-release ]] || die "no /etc/os-release; this script supports Debian and Ubuntu"
	if ! grep -Eq '^ID(_LIKE)?=[" ]*(debian|ubuntu)([ "]+|$)' /etc/os-release; then
		die "This script supports Debian and Ubuntu. Use compose.yaml on other systems."
	fi
}

pick_engine() {
	if command -v podman >/dev/null; then
		ENGINE=podman
	elif command -v docker >/dev/null; then
		ENGINE=docker
		say "Podman is not installed; using Docker with compose.yaml (no systemd unit)."
	else
		as_root apt-get update
		as_root env DEBIAN_FRONTEND=noninteractive apt-get install -y podman
		ENGINE=podman
	fi
	if [[ $ENGINE == podman ]]; then
		PODMAN_VERSION=$(podman --version | grep -oE '[0-9]+\.[0-9]+(\.[0-9]+)?' | head -n 1)
		version_ge "$PODMAN_VERSION" 4.4 && QUADLET=1
		say "Podman $PODMAN_VERSION: $( ((QUADLET)) && echo "Quadlet unit" || echo "classic systemd unit")."
	fi
}

prepare_env() {
	[[ ! -L $ENV_FILE ]] || die "Refusing a symlinked environment file"
	# Stage changes beside .env. A failed update leaves the old settings intact.
	TARGET=$ENV_FILE
	ENV_FILE=$(mktemp "$TARGET.XXXXXX")
	STAGED_ENV=$ENV_FILE
	trap 'rm -f -- "$STAGED_ENV"' EXIT
	if [[ -e $TARGET ]]; then
		[[ -f $TARGET && $(stat -c %h "$TARGET") == 1 ]] || die "Expected a private environment file"
		chmod 600 "$TARGET"
		cat "$TARGET" >"$ENV_FILE"
	else
		cat .env.example >"$ENV_FILE"
	fi
	DATA=$(dirname "$(readlink -f "$ENV_FILE")")/data
	[[ ! -L $DATA ]] || die "Refusing a symlinked data directory"
	mkdir -p "$DATA"
	chmod 700 "$DATA"
	local f
	for f in "$DATA/session.secret" "$DATA/wallet.json" "$DATA/wallet.password"; do
		[[ ! -L $f ]] || die "Refusing a symlinked secret at $f"
		if [[ -e $f ]]; then
			[[ -f $f && $(stat -c %h "$f") == 1 ]] || die "Unsafe secret file at $f"
			chmod 600 "$f"
		fi
	done
	[[ -n $(env_get SESSION_SECRET) || -f $DATA/session.secret ]] || env_set SESSION_SECRET "$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')"
	[[ -n $(env_get TRADING_MODE) ]] || env_set TRADING_MODE paper
}

build_image() {
	say "Building $IMAGE (a few minutes the first time)…"
	if [[ $ENGINE == podman ]]; then
		podman build --format docker -t "$IMAGE" -f Containerfile .
	else
		docker build -t "$IMAGE" -f Containerfile .
	fi
}

valid_hash() {
	printf '%s' "$1" | python3 -c '
import base64, sys
try:
    scheme, count, salt, key = sys.stdin.read().split("$")
    ok = (scheme == "pbkdf2_sha256" and count.isascii() and count.isdigit()
          and 600000 <= int(count) <= 2147483647
          and len(base64.b64decode(salt, validate=True)) >= 16
          and len(base64.b64decode(key, validate=True)) == 32)
except ValueError:
    ok = False
sys.exit(not ok)'
}

set_password() {
	local user pw="" hash
	user=$(env_get DASHBOARD_USERNAME)
	user=${user:-admin}
	[[ $user =~ ^[A-Za-z0-9._@-]+$ ]] || die "Invalid DASHBOARD_USERNAME"
	hash=$(env_get DASHBOARD_PASSWORD_HASH)
	if ((RECONFIGURE)) || ! valid_hash "$hash"; then
		hash=""
		if ((NONINTERACTIVE)); then
			pw=${DASHBOARD_PASSWORD:-}
			hash=${DASHBOARD_PASSWORD_HASH:-}
		else
			IFS= read -rs -p "Web panel admin password (leave blank to auto-generate a strong password): " pw || die "Input cancelled"
			echo >&2
		fi
		if [[ -z $pw && -z $hash ]]; then
			GENERATED_PASSWORD=$(python3 -c 'import secrets, string; print("".join(secrets.choice(string.ascii_letters + string.digits) for _ in range(20)))')
			pw=$GENERATED_PASSWORD
		fi
		if [[ -n $pw ]]; then
			[[ ${#pw} -ge 8 && ${#pw} -le 1024 && $pw =~ [^[:space:]] && $pw != *[[:cntrl:]]* ]] ||
				die "Use at least 8 characters and at most 1024 without control characters."
			hash=$(printf '%s\n' "$pw" | "$ENGINE" run --rm -i --network none "$IMAGE" polybot hash-password --password-stdin)
		fi
		valid_hash "$hash" || die "Invalid DASHBOARD_PASSWORD_HASH"
		env_set DASHBOARD_PASSWORD_HASH "$hash" quote
	fi
	unset DASHBOARD_PASSWORD DASHBOARD_PASSWORD_HASH
	env_set DASHBOARD_USERNAME "$user"
	env_set DASHBOARD_PASSWORD ""
}

# Host Caddy reaches the container through the loopback port. The address the bot then sees
# depends on Podman's networking (pasta, slirp4netns, rootful bridge), so measure it.
detect_proxy_peer() {
	local port cid peer=""
	cid=$("$ENGINE" run -d --rm -p "127.0.0.1::8080" "$IMAGE" python -c 'import http.server as s
class H(s.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(self.client_address[0].encode())
s.HTTPServer(("0.0.0.0", 8080), H).serve_forever()') || die "Could not start the proxy peer check"
	port=$("$ENGINE" port "$cid" 8080/tcp | head -n 1) || true
	port=${port##*:}
	if [[ ! $port =~ ^[0-9]{1,5}$ ]]; then
		"$ENGINE" rm -f "$cid" >/dev/null || true
		die "Could not identify the proxy check port"
	fi
	for _ in 1 2 3 4 5 6 7 8 9 10; do
		sleep 1
		peer=$( (exec 3<>"/dev/tcp/127.0.0.1/$port" && printf 'GET / HTTP/1.0\r\n\r\n' >&3 && tail -n 1 <&3) 2>/dev/null) || true
		[[ $peer =~ ^[0-9A-Fa-f.:]+$ ]] && break
	done
	if [[ -n $cid ]]; then "$ENGINE" rm -f "$cid" >/dev/null 2>&1 || true; fi
	if [[ $peer =~ ^[0-9A-Fa-f.:]+$ ]]; then
		env_set FORWARDED_ALLOW_IPS "$peer"
		say "The bot trusts X-Forwarded-For only from $peer, which is how it sees Caddy."
	else
		env_set FORWARDED_ALLOW_IPS ""
		die "Could not measure the proxy address. No peer is trusted."
	fi
}

set_proxy() {
	local mode port domain existing
	existing=$(env_get CADDY_DOMAIN)
	domain=$existing
	if ((NONINTERACTIVE)); then
		domain=${CADDY_DOMAIN-$domain}
		[[ ${CADDY_MODE:-} != local ]] || domain=""
	elif ((RECONFIGURE)) || [[ -z $(env_get CADDY_MODE) ]] || ! valid_hash "$(env_get DASHBOARD_PASSWORD_HASH)"; then
		IFS= read -r -p "HTTPS domain (e.g. bot.example.com, or leave blank for local SSH-only): " domain || die "Input cancelled"
	fi
	port=${HOST_PORT:-$(env_get HOST_PORT)}
	port=${port:-8090}
	validate_port "$port"
	if [[ -z $domain ]]; then
		mode=local
		env_set PUBLIC_ORIGIN "http://127.0.0.1:$port"
		env_set FORWARDED_ALLOW_IPS ""
	else
		validate_domain "$domain"
		mode=host
		if ((!RECONFIGURE)) && [[ $existing == "$domain" && $(env_get CADDY_MODE) == container ]]; then
			mode=container
		fi
		if ((NONINTERACTIVE)); then mode=${CADDY_MODE:-$mode}; fi
		[[ $mode == host || $mode == container ]] || die "Invalid CADDY_MODE"
		env_set PUBLIC_ORIGIN "https://$domain"
	fi
	env_set HOST_PORT "$port"
	env_set CADDY_DOMAIN "$domain"
	env_set CADDY_MODE "$mode"
}

install_caddy() {
	local repo=https://dl.cloudsmith.io/public/caddy/stable
	local key=/usr/share/keyrings/caddy-stable-archive-keyring.gpg
	local source=/etc/apt/sources.list.d/caddy-stable.list
	command -v caddy >/dev/null && return 0
	command -v apt-get >/dev/null && as_root apt-get update || return 1
	if ! as_root env DEBIAN_FRONTEND=noninteractive apt-get install -y caddy; then
		# Some Ubuntu releases lack a distro package. Never replace an existing apt source.
		[[ ! -e $source && ! -e $key ]] || return 1
		as_root env DEBIAN_FRONTEND=noninteractive apt-get install -y gnupg || return 1
		curl -fsSL --proto '=https' --proto-redir '=https' "$repo/gpg.key" |
			gpg --batch --dearmor | as_root install -m 644 /dev/stdin "$key" || return 1
		printf 'deb [signed-by=%s] %s/deb/debian any-version main\n' "$key" "$repo" |
			as_root install -m 644 /dev/stdin "$source" || return 1
		as_root apt-get update && as_root env DEBIAN_FRONTEND=noninteractive apt-get install -y caddy || return 1
	fi
	command -v caddy >/dev/null
}

prepare_proxy() {
	[[ $(env_get CADDY_MODE) != local ]] || return 0
	if [[ $(env_get CADDY_MODE) == host ]] && install_caddy; then
		detect_proxy_peer
	else
		say "Using container Caddy with compose.caddy.yaml."
		if [[ $ENGINE == podman ]] && ((EUID != 0)) && (($(</proc/sys/net/ipv4/ip_unprivileged_port_start) > 80)); then
			die "Install host Caddy as root. Rootless containers cannot bind ports 80/443 here."
		fi
		env_set CADDY_MODE container
		env_set FORWARDED_ALLOW_IPS 10.89.77.2
	fi
}

configure_caddy() {
	local config=/etc/caddy/Caddyfile site=/etc/caddy/conf.d/polymarket_bot.caddy
	local legacy=/etc/caddy/polymarket_bot.caddy marker="# Managed by polymarket_bot in $PWD"
	local backup="" old_site="" old_legacy="" host=0
	[[ $(env_get CADDY_MODE) != host ]] || host=1
	# Retire our old exact import without touching other sites or breaking their imports.
	if [[ -f $legacy ]] && as_root grep -Fxq "$marker" "$legacy" && as_root grep -q reverse_proxy "$legacy"; then
		old_legacy=$(as_root mktemp "$legacy.bak.XXXXXX")
		as_root cp -p "$legacy" "$old_legacy"
	fi
	if [[ -f $site ]] && as_root grep -Fxq "$marker" "$site"; then
		old_site=$(as_root mktemp "$site.bak.XXXXXX")
		as_root cp -p "$site" "$old_site"
	elif ((!host)) && [[ -z $old_legacy ]]; then
		return 0
	elif as_root test -e "$site"; then
		die "Refusing to overwrite an unmanaged Caddy site."
	fi
	if ((host)); then
		as_root mkdir -p -m 755 /etc/caddy/conf.d
		if ! as_root test -f "$config"; then as_root install -m 644 /dev/null "$config"; fi
		if ! as_root grep -Eq '^[[:space:]]*import[[:space:]]+(/etc/caddy/)?conf\.d/\*\.caddy[[:space:]]*(#.*)?$' "$config"; then
			backup=$(as_root mktemp "$config.bak.XXXXXX")
			as_root cp -p "$config" "$backup"
			printf '\nimport /etc/caddy/conf.d/*.caddy\n' | as_root tee -a "$config" >/dev/null
		fi
		{ echo "$marker"; cat "$RENDER_DIR/Caddyfile"; } | as_root install -m 644 /dev/stdin "$site"
	elif [[ -n $old_site ]]; then
		as_root rm -f "$site"
	fi
	if [[ -n $old_legacy ]]; then echo "$marker" | as_root install -m 644 /dev/stdin "$legacy"; fi
	if ! as_root caddy validate --config "$config" --adapter caddyfile; then
		[[ -z $backup ]] || as_root cp -p "$backup" "$config"
		[[ -z $old_legacy ]] || as_root mv "$old_legacy" "$legacy"
		if [[ -n $old_site ]]; then as_root mv "$old_site" "$site"; elif ((host)); then as_root rm -f "$site"; fi
		die "Caddy validation failed. Restored the previous configuration."
	fi
	[[ -z $old_site ]] || as_root rm -f "$old_site"
	[[ -z $old_legacy ]] || as_root rm -f "$old_legacy"
	if ((host)); then
		if command -v ufw >/dev/null && as_root env LC_ALL=C ufw status | grep '^Status: active' >/dev/null; then
			as_root ufw allow 80/tcp
			as_root ufw allow 443/tcp
		fi
		as_root systemctl enable --now caddy
	fi
	as_root systemctl reload caddy
}

quadlet_accepts() { # quadlet_accepts DIR: does this Podman's Quadlet understand every key?
	local bin result
	local args=(-dryrun)
	((EUID == 0)) || args+=(-user)
	for bin in /usr/libexec/podman/quadlet /usr/lib/podman/quadlet /usr/lib/systemd/system-generators/podman-system-generator; do
		[[ -x $bin ]] || continue
		result=$(QUADLET_UNIT_DIRS=$(readlink -f "$1") "$bin" "${args[@]}" 2>&1) || return 1
		[[ $result == *polymarket-bot.service* && $result == *ExecStart=* ]]
		return $?
	done
	return 1
}

compose_up() {
	local files=(--env-file "$ENV_FILE" -f compose.yaml)
	[[ $(env_get CADDY_MODE) == container ]] && files+=(-f compose.caddy.yaml)
	export IMAGE POLYBOT_ENV_FILE POLYBOT_DATA_DIR POLYBOT_CADDYFILE POLYBOT_USERNS POLYBOT_USER
	POLYBOT_ENV_FILE=$(readlink -f "$ENV_FILE")
	POLYBOT_DATA_DIR=$DATA
	POLYBOT_CADDYFILE=$(readlink -f "$RENDER_DIR/Caddyfile")
	if [[ $ENGINE == podman ]]; then
		if podman compose version >/dev/null 2>&1; then
			podman compose "${files[@]}" up -d --force-recreate
		else
			if ! command -v podman-compose >/dev/null; then
				as_root apt-get update
				as_root env DEBIAN_FRONTEND=noninteractive apt-get install -y podman-compose
			fi
			podman-compose "${files[@]}" up -d --force-recreate
		fi
		"${SYSTEMCTL[@]}" enable podman-restart.service || say "Enable podman-restart.service to start the containers at boot."
	else
		docker compose "${files[@]}" up -d --force-recreate
	fi
}

install_unit() {
	local dir uid gid
	POLYBOT_USERNS=host
	if ((EUID == 0)); then
		# UID 1000 on the host often belongs to a human. Never assign that user the wallet.
		if ! id -u polybot >/dev/null 2>&1; then
			useradd --system --user-group --no-create-home --shell /usr/sbin/nologin polybot
		fi
		uid=$(id -u polybot)
		gid=$(id -g polybot)
		[[ $uid != 0 && $(getent passwd polybot) =~ /(nologin|false)$ ]] || die "Expected a dedicated non-login polybot user"
		[[ -z $(find "$DATA" -type f -links +1 -print -quit) ]] || die "Refusing to change ownership of linked data files"
		chown -hR "$uid:$gid" "$DATA"
		chown "$uid:$gid" "$ENV_FILE"
		sed -i "/^\[Container\]$/a User=$uid\nGroup=$gid" "$RENDER_DIR/polymarket-bot.container"
		sed -i "/--name polymarket-bot /s/--name/--user $uid:$gid --name/" "$RENDER_DIR/polymarket-bot.service"
	else
		uid=$(id -u)
		gid=$(id -g)
		if [[ $ENGINE == podman ]]; then
			if version_ge "$PODMAN_VERSION" 4.3; then
				uid=1000
				gid=1000
				POLYBOT_USERNS=keep-id:uid=1000,gid=1000
			else
				POLYBOT_USERNS=keep-id
				sed -i "s/keep-id:uid=1000,gid=1000/keep-id --user $uid:$gid/" "$RENDER_DIR/polymarket-bot.service"
			fi
			# Early Quadlet supports PodmanArgs but has no UserNS key.
			if ((QUADLET)) && ! version_ge "$PODMAN_VERSION" 4.6; then
				sed -i '/^UserNS=/d; s/^PodmanArgs=/PodmanArgs=--userns=keep-id:uid=1000,gid=1000 /' "$RENDER_DIR/polymarket-bot.container"
			fi
			loginctl enable-linger "$(id -un)" 2>/dev/null ||
				say "To keep the bot running after logout: sudo loginctl enable-linger $(id -un)"
		fi
	fi
	POLYBOT_USER=$uid:$gid
	if [[ $ENGINE == docker || $(env_get CADDY_MODE) == container ]]; then
		compose_up
		return
	fi
	if ((QUADLET)); then
		dir=/etc/containers/systemd
		((EUID == 0)) || dir=$HOME/.config/containers/systemd
		mkdir -p "$dir"
		if quadlet_accepts "$RENDER_DIR"; then
			install -m 644 "$RENDER_DIR/polymarket-bot.container" "$dir/"
			"${SYSTEMCTL[@]}" daemon-reload
			"${SYSTEMCTL[@]}" restart polymarket-bot.service
		else
			QUADLET=0
			say "This Podman's Quadlet rejected the unit; installing the classic unit instead."
		fi
	fi
	if ((!QUADLET)); then
		dir=/etc/systemd/system
		((EUID == 0)) || dir=$HOME/.config/systemd/user
		mkdir -p "$dir"
		install -m 644 "$RENDER_DIR/polymarket-bot.service" "$dir/"
		"${SYSTEMCTL[@]}" daemon-reload
		"${SYSTEMCTL[@]}" enable polymarket-bot.service
		"${SYSTEMCTL[@]}" restart polymarket-bot.service
	fi
}

summary() {
	local port
	port=$(env_get HOST_PORT)
	for _ in {1..30}; do
		if [[ $(curl --noproxy '*' -s --max-time 2 -o /dev/null -w '%{http_code}' "http://127.0.0.1:$port/healthz") == 200 ]]; then
			say "polymarket_bot health check passed on 127.0.0.1:$port."
			say "------------------------------------------------------------"
			say "Web Panel URL: $(env_get PUBLIC_ORIGIN)"
			say "Username: $(env_get DASHBOARD_USERNAME)"
			say "Password: ${GENERATED_PASSWORD:-(your password)}"
			say "Next step: Sign in to the web panel -> System -> AI Providers to connect Plan OAuth (Codex, Antigravity, Claude Code) or API keys."
			say "------------------------------------------------------------"
			if [[ $(env_get CADDY_MODE) == local ]]; then
				say "Remote access: ssh -N -L $port:127.0.0.1:$port user@this-server"
			else
				say "HTTPS requires public DNS and open ports 80 and 443. The check covered the loopback service only."
			fi
			say "Diagnostics: $ENGINE exec polymarket-bot polybot doctor"
			return
		fi
		sleep 1
	done
	die "Dashboard health check failed. Inspect $ENGINE logs polymarket-bot."
}

main() {
	local arg
	for arg in "$@"; do
		case $arg in
		--render-only) render; say "Rendered into $RENDER_DIR/"; return ;;
		--non-interactive) NONINTERACTIVE=1 ;;
		--reconfigure) RECONFIGURE=1 ;;
		-h | --help) sed -n '2,12p' "${BASH_SOURCE[0]}"; return ;;
		*) die "unknown option '$arg' (try --help)" ;;
		esac
	done
	case $NONINTERACTIVE in
	1) exec </dev/null ;;
	0) exec </dev/tty || die "Use --non-interactive if there is no terminal." ;;
	*) die "NONINTERACTIVE must be 0 or 1." ;;
	esac
	export -n DASHBOARD_PASSWORD DASHBOARD_PASSWORD_HASH
	check_os
	pick_engine
	prepare_env
	set_proxy
	build_image
	set_password
	prepare_proxy
	if [[ $(env_get CADDY_MODE) != host ]]; then configure_caddy; fi
	mv "$ENV_FILE" "$TARGET"
	trap - EXIT
	if [[ -n $GENERATED_PASSWORD ]]; then
		trap 'say "Setup did not finish. Run ./setup.sh --reconfigure to choose a new password." >&2' EXIT
	fi
	ENV_FILE=$TARGET
	render
	install_unit
	if [[ $(env_get CADDY_MODE) == host ]]; then configure_caddy; fi
	summary
	trap - EXIT
}

main "$@"
