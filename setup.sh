#!/usr/bin/env bash
# polybot setup for Debian and Ubuntu. Safe to run again; it keeps what is already set.
#
#   ./setup.sh                 write .env, hash the dashboard password, build the image,
#                              install a systemd unit (Quadlet on Podman >= 4.4) and start it
#   ./setup.sh --render-only   only render deploy/rendered/ from an existing .env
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

say() { printf '%s\n' "$*"; }
die() {
	printf 'setup.sh: %s\n' "$*" >&2
	exit 1
}
ask_yes() { # ask_yes "Question?" y|n
	local answer
	read -r -p "$1 [$([[ $2 == y ]] && echo Y/n || echo y/N)] " answer
	answer=${answer:-$2}
	[[ ${answer,,} == y* ]]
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
	[[ ${3:-} == quote ]] && value="'$value'"
	tmp=$(mktemp "$ENV_FILE.XXXXXX")
	K=$1 V=$value awk 'BEGIN { k = ENVIRON["K"]; v = ENVIRON["V"] }
		$0 ~ "^[[:space:]]*(export[[:space:]]+)?" k "[[:space:]]*=" { if (!done) print k "=" v; done = 1; next }
		{ print }
		END { if (!done) print k "=" v }' "$ENV_FILE" >"$tmp"
	chmod 600 "$tmp"
	mv "$tmp" "$ENV_FILE"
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
	if [[ ! $port =~ ^[0-9]{1,5}$ ]] || ((10#$port < 1 || 10#$port > 65535)); then
		die "HOST_PORT must be a port number"
	fi
	if [[ ! $domain =~ ^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?$ ]] || ((${#domain} > 253)); then
		die "CADDY_DOMAIN must be a plain host name"
	fi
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
	elif ((EUID == 0)) && ask_yes "Podman is not installed. Install it with apt-get now?" y; then
		apt-get update -q && apt-get install -y -q podman
		ENGINE=podman
	else
		die "install Podman first: sudo apt-get install -y podman"
	fi
	if [[ $ENGINE == podman ]]; then
		PODMAN_VERSION=$(podman --version | grep -oE '[0-9]+\.[0-9]+(\.[0-9]+)?' | head -n 1)
		version_ge "$PODMAN_VERSION" 4.4 && QUADLET=1
		say "Podman $PODMAN_VERSION: $( ((QUADLET)) && echo "Quadlet unit" || echo "classic systemd unit")."
	fi
}

prepare_env() {
	[[ ! -L $ENV_FILE ]] || die "Refusing a symlinked environment file"
	if [[ ! -f $ENV_FILE ]]; then
		cp .env.example "$ENV_FILE"
		say "Created $ENV_FILE from .env.example."
	fi
	[[ -f $ENV_FILE && $(stat -c %h "$ENV_FILE") == 1 ]] || die "Expected a private environment file"
	chmod 600 "$ENV_FILE"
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
	[[ -n $(env_get SESSION_SECRET) ]] || env_set SESSION_SECRET "$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')"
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

set_password() {
	local user answer pw pw2 hash
	if [[ -n $(env_get DASHBOARD_PASSWORD_HASH) ]] && ! ask_yes "Change the dashboard password?" n; then return; fi
	user=$(env_get DASHBOARD_USERNAME)
	read -r -p "Dashboard username [${user:-admin}]: " answer
	user=${answer:-${user:-admin}}
	[[ $user =~ ^[A-Za-z0-9._@-]+$ ]] || die "use letters, digits and . _ @ - in the username"
	while :; do
		read -r -s -p "Dashboard password (8 or more characters): " pw && echo
		read -r -s -p "Again: " pw2 && echo
		[[ $pw == "$pw2" ]] || { say "They differ; try again." && continue; }
		((${#pw} >= 8)) || { say "Too short; try again." && continue; }
		break
	done
	# Hashed inside the image (no network); only the hash is written to .env.
	hash=$(printf '%s\n' "$pw" | "$ENGINE" run --rm -i --network none "$IMAGE" polybot hash-password --password-stdin)
	unset pw pw2
	[[ $hash == pbkdf2_sha256\$* ]] || die "hashing the password failed"
	env_set DASHBOARD_USERNAME "$user"
	env_set DASHBOARD_PASSWORD_HASH "$hash" quote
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
	local mode port domain answer
	mode=$(env_get CADDY_MODE)
	port=$(env_get HOST_PORT)
	port=${port:-8090}
	say "How will you open the console?"
	say "  host       Caddy already runs on this server; it gets a site block to import"
	say "  container  run Caddy in a container next to the bot (compose.caddy.yaml)"
	say "  local      not on the web; use an SSH tunnel to 127.0.0.1:$port"
	read -r -p "Choice [${mode:-host}]: " answer
	mode=${answer:-${mode:-host}}
	case $mode in host | container | local) ;; *) die "choose host, container or local" ;; esac
	if [[ $mode == local ]]; then
		env_set PUBLIC_ORIGIN "http://127.0.0.1:$port"
		env_set FORWARDED_ALLOW_IPS ""
		env_set CADDY_DOMAIN ""
	else
		domain=$(env_get CADDY_DOMAIN)
		read -r -p "Domain name pointing at this server${domain:+ [$domain]}: " answer
		domain=${answer:-$domain}
		[[ $domain =~ ^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?$ ]] || die "HTTPS needs a valid domain name"
		env_set CADDY_DOMAIN "$domain"
		env_set PUBLIC_ORIGIN "https://$domain"
	fi
	env_set CADDY_MODE "$mode"
	case $mode in
	container) env_set FORWARDED_ALLOW_IPS 10.89.77.2 ;;
	host) detect_proxy_peer ;;
	esac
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
		if ((EUID != 0)) && (($(</proc/sys/net/ipv4/ip_unprivileged_port_start) > 80)) && [[ ${files[*]} == *caddy* ]]; then
			die "Rootless Caddy cannot bind ports 80/443 on this host. Choose host Caddy or configure permission to bind those ports first."
		fi
		if podman compose version >/dev/null 2>&1; then
			podman compose "${files[@]}" up -d
		elif command -v podman-compose >/dev/null; then
			podman-compose "${files[@]}" up -d
		else
			die "install podman-compose (>= 1.1) to run compose.yaml"
		fi
		"${SYSTEMCTL[@]}" enable podman-restart.service || say "Enable podman-restart.service to start the containers at boot."
	else
		docker compose "${files[@]}" up -d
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
	local mode port domain
	mode=$(env_get CADDY_MODE)
	port=$(env_get HOST_PORT)
	port=${port:-8090}
	domain=$(env_get CADDY_DOMAIN)
	say ""
	say "Done. The bot runs in $(env_get TRADING_MODE) mode; the console listens on 127.0.0.1:$port only."
	case $mode in
	host)
		say "Install the site file: sudo install -m 644 $(readlink -f "$RENDER_DIR")/Caddyfile /etc/caddy/polybot.caddy"
		say "Add 'import /etc/caddy/polybot.caddy' to /etc/caddy/Caddyfile, then run sudo systemctl reload caddy."
		say "Then open https://$domain"
		;;
	container) say "Caddy serves https://$domain once DNS points here." ;;
	*) say "From your computer: ssh -L $port:127.0.0.1:$port this-server, then open http://127.0.0.1:$port" ;;
	esac
	say "Check it any time: $ENGINE exec polymarket-bot polybot doctor"
}

main() {
	case ${1:-} in
	--render-only)
		render
		say "Rendered into $RENDER_DIR/"
		return
		;;
	"") ;;
	-h | --help)
		sed -n '2,10p' "${BASH_SOURCE[0]}"
		return
		;;
	*) die "unknown option '$1' (try --help)" ;;
	esac
	check_os
	pick_engine
	prepare_env
	build_image
	set_password
	set_proxy
	render
	install_unit
	summary
}

main "$@"
