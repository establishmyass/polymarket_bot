#!/usr/bin/env bash
# Install or update polymarket_bot on Debian / Ubuntu.
# https://github.com/establishmyass/polymarket_bot
set -euo pipefail
umask 077

die() { printf 'install.sh: %s\n' "$*" >&2; exit 1; }

bootstrap() {
	local tool
	local packages=() elevate=()
	if [[ ! -r /etc/os-release ]] || ! grep -Eq '^ID="?(debian|ubuntu)"?$' /etc/os-release; then
		die "This installer supports Debian and Ubuntu."
	fi
	for tool in git curl python3; do
		command -v "$tool" >/dev/null || packages+=("$tool")
	done
	[[ $(dpkg-query -W -f='${db:Status-Status}' ca-certificates 2>/dev/null) == installed ]] ||
		packages+=(ca-certificates)
	command -v podman >/dev/null || command -v docker >/dev/null || packages+=(podman)
	((${#packages[@]})) || return 0
	if ((EUID != 0)); then
		command -v sudo >/dev/null || die "Install these packages as root first: ${packages[*]}"
		elevate=(sudo -n)
	fi
	"${elevate[@]}" apt-get update
	"${elevate[@]}" env DEBIAN_FRONTEND=noninteractive apt-get install -y "${packages[@]}"
}

install_bot() {
	local repo=https://github.com/establishmyass/polymarket_bot.git
	local dir origin
	local secrets=(DASHBOARD_PASSWORD DASHBOARD_PASSWORD_HASH)
	export -n "${secrets[@]}"
	if ((EUID == 0)); then dir=/opt/polymarket_bot; else dir=$HOME/polymarket_bot; fi
	dir=${INSTALL_DIR:-$dir}
	dir=${dir%/}
	[[ $dir =~ ^/[a-zA-Z0-9._+/-]+$ && $(realpath -m -- "$dir") == "$dir" && ! -L $dir ]] ||
		die "INSTALL_DIR must be an absolute directory without links, spaces or traversal."
	if [[ -e $dir ]]; then
		[[ -d $dir && -O $dir && -w $dir && ! -L $dir/.git ]] ||
			die "INSTALL_DIR must be a writable directory owned by this user."
		[[ -d $dir/.git || -z $(ls -A "$dir") ]] || die "INSTALL_DIR is not empty or a Git checkout."
	fi
	bootstrap
	export GIT_TERMINAL_PROMPT=0
	if [[ -d $dir/.git ]]; then
		cd "$dir"
		origin=$(git remote get-url origin)
		case ${origin%.git} in
		https://github.com/establishmyass/polymarket_bot) ;;
		https://github.com/establishmyass/polymarket) git remote set-url origin "$repo" ;;
		*) die "Unexpected origin. Choose a polymarket_bot checkout." ;;
		esac
		git fetch origin master
		# Never let a checkout or reset replace the operator's ignored secrets or ledger.
		[[ -z $(git ls-files -- .env data) && -z $(git ls-tree --name-only origin/master -- .env data) ]] ||
			die "Refusing to replace a tracked .env or data directory."
		if git show-ref --verify --quiet refs/heads/master; then
			[[ -z $(git ls-tree --name-only master -- .env data) ]] || die "Local master tracks private files."
			git checkout -f master
		else
			git checkout -f -b master origin/master
		fi
		git reset --hard origin/master
	else
		git clone --branch master -- "$repo" "$dir"
		cd "$dir"
	fi
	export "${secrets[@]}" NONINTERACTIVE
	./setup.sh "$@"
}

# Keep the entire bootstrap, including child processes, off the curl stream.
main() {
	local arg
	NONINTERACTIVE=${NONINTERACTIVE:-0}
	for arg in "$@"; do
		case $arg in
		--non-interactive) NONINTERACTIVE=1 ;;
		--reconfigure) ;;
		-h | --help) echo "Usage: install.sh [--non-interactive] [--reconfigure]"; return ;;
		*) die "Usage: install.sh [--non-interactive] [--reconfigure]" ;;
		esac
	done
	case $NONINTERACTIVE in
	1) install_bot "$@" </dev/null ;;
	0)
		(: </dev/tty) 2>/dev/null || die "No terminal. Use --non-interactive."
		install_bot "$@" </dev/tty
		;;
	*) die "NONINTERACTIVE must be 0 or 1." ;;
	esac
}

main "$@"
