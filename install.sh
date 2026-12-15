#!/usr/bin/env bash
# Install or update polymarket_bot on Debian / Ubuntu.
# https://github.com/establishmyass/polymarket_bot
set -euo pipefail
umask 077

die() { printf 'install.sh: %s\n' "$*" >&2; exit 1; }

bootstrap() {
	local tool reply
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
		elevate=(sudo)
		((NONINTERACTIVE)) && elevate+=(-n)
	fi
	if ((!NONINTERACTIVE)); then
		read -r -p "Install ${packages[*]} using apt-get? [Y/n] " reply
		[[ ${reply,,} =~ ^(y|yes)?$ ]] || die "Missing required packages."
	fi
	"${elevate[@]}" apt-get update
	"${elevate[@]}" env DEBIAN_FRONTEND=noninteractive apt-get install -y "${packages[@]}"
}

install_bot() {
	local repo=https://github.com/establishmyass/polymarket_bot.git
	local dir reply origin
	local secrets=(DASHBOARD_PASSWORD DASHBOARD_PASSWORD_HASH LLM_API_KEY ANTHROPIC_API_KEY GEMINI_API_KEY TELEGRAM_BOT_TOKEN)
	export -n "${secrets[@]}"
	if ((EUID == 0)); then dir=/opt/polymarket_bot; else dir=$HOME/polymarket_bot; fi
	dir=${INSTALL_DIR:-$dir}
	if ((!NONINTERACTIVE)); then
		read -r -p "Install directory [$dir]: " reply
		dir=${reply:-$dir}
	fi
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
		[[ $(git branch --show-current) == master && -z $(git status --porcelain --untracked-files=no) ]] ||
			die "Use a clean master checkout. Save local changes before upgrading."
		git pull --ff-only origin master
		[[ $(git rev-parse HEAD) == "$(git rev-parse FETCH_HEAD)" ]] || die "Local commits are ahead of master."
	else
		git clone --branch master -- "$repo" "$dir"
		cd "$dir"
	fi
	if ((NONINTERACTIVE)); then
		export "${secrets[@]}"
		./setup.sh --non-interactive </dev/null
	else
		./setup.sh </dev/tty
	fi
}

# Keep the entire bootstrap, including child processes, off the curl stream.
main() {
	(( $# <= 1 )) || die "Usage: install.sh [--non-interactive]"
	case ${1:-} in
	--non-interactive) NONINTERACTIVE=1 ;;
	-h | --help) echo "Usage: install.sh [--non-interactive] (see README.md for environment variables)"; return ;;
	"") NONINTERACTIVE=${NONINTERACTIVE:-0} ;;
	*) die "Usage: install.sh [--non-interactive]" ;;
	esac
	case $NONINTERACTIVE in
	1) install_bot </dev/null ;;
	0)
		(: </dev/tty) 2>/dev/null || die "No terminal. Use --non-interactive and supply dashboard credentials."
		install_bot </dev/tty
		;;
	*) die "NONINTERACTIVE must be 0 or 1." ;;
	esac
}

main "$@"
