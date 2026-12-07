#!/usr/bin/env bash
# Builds, checks and retires the Bugnet base image artifacts on each provider, CP 19.7.
#
# scripts/image.sh build PROVIDER --channel dev|prod [--version V] [--env FILE] [--dry-run]
# scripts/image.sh check PROVIDER... --channel dev|prod [--version V] [--env FILE] [--dry-run]
# scripts/image.sh retire PROVIDER --version V [--channel dev|prod] [--env FILE] [--dry-run]
#
# PROVIDER is e2b, boxd, koyeb, boat or self, and build takes one. Run deploy/image/build.sh first,
# which starts deploy/image/builds/<channel>-<version>.json with the OCI digest. build adds a
# provider's artifacts to that record, check starts fresh sandboxes from them and prints the
# settings block to paste, and retire deletes an old version's artifacts. Keys come from .env, or
# from the file --env names, and an empty one fails by name without its value ever being printed.
# Boat's image key is typed at a prompt by bugnet-dev, never read from a file. Every step but
# self's calls a provider, so only the controller runs this, and each such step costs a little on
# the provider's account. self's steps run on Bugnet's own server and cost nothing.
# self is Bugnet's own server over admin SSH, BUGNET_SELF_SSH holding the ssh arguments, host last
# build self pulls the base CI made and builds each size's template there
# check self clones each template twice and compares them, retire self removes a version's own
# --dry-run prints each step on the self host instead of taking it, and takes self alone
# shellcheck disable=SC1090
set -euo pipefail

cd "$(dirname "$0")/.."

usage() {
	echo "usage: scripts/image.sh build PROVIDER --channel dev|prod [--version V] [--env FILE]" \
		"[--dry-run]" >&2
	echo "       scripts/image.sh check PROVIDER... --channel dev|prod [--version V]" \
		"[--env FILE] [--dry-run]" >&2
	echo "       scripts/image.sh retire PROVIDER --version V [--channel dev|prod]" \
		"[--env FILE] [--dry-run]" >&2
	exit 2
}

die() {
	echo "image: $*" >&2
	exit 1
}

[ $# -gt 0 ] || usage
command=$1
shift
case $command in
build | check | retire) ;;
*) usage ;;
esac

channel=
version=
envfile=.env
dry=0
names=()
while [ $# -gt 0 ]; do
	case $1 in
	--dry-run)
		dry=1
		shift
		;;
	--channel | --version | --env)
		[ -n "${2:-}" ] || die "$1 needs a value"
		case $1 in
		--channel) channel=$2 ;;
		--version) version=$2 ;;
		--env) envfile=$2 ;;
		esac
		shift 2
		;;
	--*) die "unknown option $1" ;;
	*)
		names+=("$1")
		shift
		;;
	esac
done

for p in ${names[@]+"${names[@]}"}; do
	case $p in
	e2b | boxd | koyeb | boat | self) ;;
	*) die "unknown provider $p, want e2b, boxd, koyeb, boat or self" ;;
	esac
done
[ ${#names[@]} -gt 0 ] || usage
if [ "$command" != check ] && [ ${#names[@]} -ne 1 ]; then
	die "$command takes one provider"
fi
case $command in
build | check)
	case $channel in dev | prod) ;; *) die "--channel must be dev or prod" ;; esac
	;;
retire)
	# a retire names its version, never the one VERSION builds
	[ -n "$version" ] || die "retire needs --version"
	[ -z "$channel" ] || case $channel in dev | prod) ;; *) die "--channel must be dev or prod" ;; esac
	;;
esac

# self needs no provider key, its steps run over admin SSH
keyed=0
for p in "${names[@]}"; do
	[ "$p" = self ] || keyed=1
done
if ((keyed && dry)); then
	die "--dry-run takes self alone"
fi
if ((keyed)); then
	[ -f "$envfile" ] ||
		die "$envfile is missing, copy .env.example to .env and paste the keys there"
	set -a
	. "$envfile"
	set +a
fi

# need fails naming a key that is empty, never printing a value
need() {
	local key
	for key in "$@"; do
		[ -n "${!key:-}" ] || die "$key is empty in $envfile, paste the key there"
	done
}

# keyOf names the environment variable of a provider's runtime key
keyOf() {
	case $1 in
	e2b) echo E2B_API_KEY ;;
	boxd) echo BOXD_API_KEY ;;
	koyeb) echo KOYEB_API_TOKEN ;;
	boat) echo BOAT_API_KEY ;;
	esac
}

: "${version:=$(tr -d '[:space:]' <deploy/image/VERSION)}"
# the version reaches a path and the self host's shell, so it is checked for every command
[[ $version =~ ^[0-9]{4}\.[0-9]{2}\.[0-9]{1,6}$ ]] || die "--version must look like 2026.12.1"
record=deploy/image/builds/$channel-$version.json

# merge adds a JSON object under one key of the build record
merge() { # merge KEY JSON
	local tmp
	tmp=$(mktemp)
	# build runs under ||, where set -e is off, so a failed step must not reach the record
	if ! jq --argjson part "$2" --arg key "$1" '.[$key] = ((.[$key] // {}) + $part)' "$record" \
		>"$tmp"; then
		rm -f "$tmp"
		die "the $1 part is not JSON, $record is unchanged"
	fi
	mv "$tmp" "$record"
}

# record_self merges the self part, which a dry run prints instead
record_self() {
	if ((dry)); then
		printf '+ merge self %s into %s\n' "$1" "$record"
		return
	fi
	merge self "$1"
}

# selfSSH runs one bugnet-hostctl command as root on the self host, the caller checks its words
self_ssh="${BUGNET_SELF_SSH:-"-i $HOME/.ssh/bugnet_sandbox -o BatchMode=yes bugnet@62.210.129.131"}"
hostctl=/opt/bugnet/host/current/bugnet-hostctl
selfSSH() {
	if ((dry)); then
		printf '+ ssh %s sudo -n %s %s\n' "$self_ssh" "$hostctl" "$*" >&2
		return
	fi
	# the arguments are words the script checked, so the remote shell sees no quoting of ours
	# shellcheck disable=SC2086,SC2029
	ssh $self_ssh "sudo -n $hostctl $*"
}

# selfField reads one checked field of the record's self section
selfField() { # selfField KEY REGEX
	local v
	v=$(jq -r --arg k "$1" '.self[$k] // empty' "$record")
	[[ $v =~ $2 ]] || die "$record has no self.$1 of the right shape, run CI's self-base job first"
	echo "$v"
}

need_record() {
	[ -f "$record" ] || die "$record is missing, run deploy/image/build.sh --channel $channel first"
}

build() {
	need_record
	local payload=deploy/image/dist/payload-$channel-$version.tar.gz
	case $1 in
	e2b)
		need E2B_API_KEY
		local ref part
		ref=$(jq -r '.oci.ref // empty' "$record")
		[ -n "$ref" ] || die "$record names no OCI digest"
		part=$(mktemp)
		local script=build
		[ "$channel" = dev ] && script=build:dev
		(cd deploy/e2b && IMAGE_REF=$ref IMAGE_VERSION=$version IMAGE_CHANNEL=$channel \
			E2B_RECORD=$part pnpm run "$script") || die "the E2B template build failed"
		merge e2b "$(jq '{templates: .templates}' "$part")"
		rm -f "$part"
		;;
	koyeb)
		# Koyeb pulls the registry image itself, so there is nothing to build
		[ -n "$(jq -r '.oci.ref // empty' "$record")" ] || die "$record names no OCI digest"
		merge koyeb "$(jq '{ref: .oci.ref}' "$record")"
		;;
	boxd)
		need BOXD_API_KEY
		local extra=()
		local from
		from=$(jq -r '.boxd.from_oci // empty' "$record")
		if [ -n "$from" ]; then extra+=(--from-oci "$from"); fi
		go run ./cmd/bugnet-dev image build --provider boxd --channel "$channel" \
			--version "$version" --payload "$payload" --record "$record" ${extra[@]+"${extra[@]}"}
		;;
	boat)
		go run ./cmd/bugnet-dev image build --provider boat --channel "$channel" \
			--version "$version" --payload "$payload" --record "$record"
		;;
	self)
		local digest base kernel blob lines part
		# build runs under ||, where set -e is off, so each read stops the build itself
		digest=$(selfField digest '^sha256:[0-9a-f]{64}$') || exit 1
		base=$(selfField base_sha256 '^[0-9a-f]{64}$') || exit 1
		kernel=$(selfField kernel_sha256 '^[0-9a-f]{64}$') || exit 1
		blob=$(selfField blob_sha256 '^[0-9a-f]{64}$') || exit 1
		[ "$digest" = "sha256:$blob" ] || die "$record's self.digest is not its blob"
		selfSSH image pull "$digest" --version "$version" --base-sha256 "$base" \
			--kernel-sha256 "$kernel" || die "the pull of $digest failed"
		selfSSH template build --version "$version" || die "the template build failed"
		lines=$(selfSSH template list) || die "the template list failed"
		# one JSON object a line, the sizes of this version into the record's self.templates
		part=$(printf '%s\n' "$lines" | jq -s --arg v "$version" \
			'{templates: (map(select(.version == $v and .ready)) |
			  map({(.size): {mem_bytes, non_zero_bytes}}) | add // {})}') ||
			die "the template list is not JSON lines"
		record_self "$part"
		;;
	esac
}

check() {
	need_record
	if [ "$1" = self ]; then
		selfSSH template check --version "$version"
		return
	fi
	need "$(keyOf "$1")"
	local args=()
	case $1 in
	e2b) while IFS= read -r line; do args+=("$line"); done < <(jq -r \
		'.e2b.templates[]? | "--ref\n" + .size + "=" + .id' "$record") ;;
	boxd) while IFS= read -r line; do args+=("$line"); done < <(jq -r \
		'.boxd.refs | to_entries[]? | "--ref\n" + .key + "=" + .value' "$record") ;;
	koyeb | boat) args=(--ref "$(jq -r --arg p "$1" '.[$p].ref // empty' "$record")") ;;
	esac
	[ ${#args[@]} -gt 0 ] || die "$record names no $1 artifact, run build $1 first"
	go run ./cmd/bugnet-dev image check --provider "$1" --channel "$channel" \
		--version "$version" --record "$record" "${args[@]}"
}

retire() {
	local ch=${channel:-}
	if [ "$1" = self ]; then
		selfSSH template retire "$version"
		return
	fi
	need "$(keyOf "$1")" BUGNET_OPERATOR_TOKEN
	go run ./cmd/bugnet-dev image retire --provider "$1" --version "$version" \
		${ch:+--channel "$ch"}
}

status=0
case $command in
build) build "${names[0]}" || status=1 ;;
check)
	for p in "${names[@]}"; do
		if ! check "$p"; then
			echo "image: the check of $p failed" >&2
			status=1
		fi
	done
	;;
retire) retire "${names[0]}" || status=1 ;;
esac
exit $status
