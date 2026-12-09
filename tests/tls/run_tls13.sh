#!/usr/bin/env bash
#
# TLS 1.3 beside TLS 1.2, against a real server.
#
# For each `protocols` setting of the server: generate a CA, a server
# certificate and two client certificates with openssl, start one Aerospike
# Enterprise container that asks every client for a certificate and has
# access control off, run the tls13 tests against it, then remove the
# container. Files live under target/tls13 and are regenerated on every run.
#
# The last test of each run puts one client certificate on the server's
# cert-blacklist, which the server reads again every second
# (tls-refresh-period 1), so it is run on its own after the others.
#
# The server must know TLS 1.3 (protocols TLSv1.3): 8.2.1 or later.
#
# Required environment:
#   AEROSPIKE_IMAGE             Enterprise server image
#   AEROSPIKE_FEATURES_FILE     feature-key file, or
#   AEROSPIKE_FEATURES_CONTENT  feature-key file content (e.g. from a CI secret)
# Optional environment:
#   TLS13_PORT                  host port mapped to the container TLS port 4333 (default 4533)
#   TLS13_SKIP_BUILD            set to 1 to skip building the test binary first
#   CONTAINER_ENGINE            docker (default) or podman
#
# Usage: tests/tls/run_tls13.sh [run ...]   (no arguments runs every run: tls13 tls12 both)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
WORK_DIR="$ROOT_DIR/target/tls13"
PORT="${TLS13_PORT:-4533}"
PREFIX="tls13-$$"
ENGINE="${CONTAINER_ENGINE:-docker}"
FEATURES="async,serialization,rt-tokio,tls"
TLS_NAME="tls13.example.com"

die() {
	echo "ERROR: $*" >&2
	exit 2
}

command -v "$ENGINE" >/dev/null 2>&1 || die "$ENGINE CLI not found"
"$ENGINE" info >/dev/null 2>&1 || die "$ENGINE daemon not reachable"
command -v openssl >/dev/null 2>&1 || die "openssl not found"
[ -n "${AEROSPIKE_IMAGE:-}" ] || die "AEROSPIKE_IMAGE is not set"
if [ -n "${AEROSPIKE_FEATURES_FILE:-}" ]; then
	[ -z "${AEROSPIKE_FEATURES_CONTENT:-}" ] || die "set only one of AEROSPIKE_FEATURES_FILE and AEROSPIKE_FEATURES_CONTENT"
	[ -r "$AEROSPIKE_FEATURES_FILE" ] || die "AEROSPIKE_FEATURES_FILE '$AEROSPIKE_FEATURES_FILE' is not readable"
elif [ -z "${AEROSPIKE_FEATURES_CONTENT:-}" ]; then
	die "AEROSPIKE_FEATURES_FILE or AEROSPIKE_FEATURES_CONTENT must be set"
fi

STARTED=()

# Removes a container, and tries again while it is still there: a removal
# that fails leaves the port taken for the next run.
remove() {
	local i
	for i in 1 2 3 4 5; do
		"$ENGINE" rm -f "$1" >/dev/null 2>&1 || true
		"$ENGINE" container exists "$1" >/dev/null 2>&1 || return 0
		sleep 1
	done
	echo "WARNING: container $1 was not removed" >&2
}

cleanup() {
	for c in "${STARTED[@]+"${STARTED[@]}"}"; do
		remove "$c"
	done
	[ -z "${AEROSPIKE_FEATURES_CONTENT:-}" ] || rm -f "$WORK_DIR/features.conf"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# name|the server's protocols setting
RUNS=(
	"tls13|TLSv1.3"
	"tls12|TLSv1.2"
	"both|TLSv1.2,+TLSv1.3"
)

if [ $# -gt 0 ]; then
	SELECTED=()
	for want in "$@"; do
		found=0
		for r in "${RUNS[@]}"; do
			if [ "${r%%|*}" = "$want" ]; then
				SELECTED+=("$r")
				found=1
			fi
		done
		[ $found = 1 ] || die "unknown run '$want'"
	done
	RUNS=("${SELECTED[@]}")
fi

if [ "${TLS13_SKIP_BUILD:-0}" != "1" ]; then
	echo "Building the tls13 test"
	(cd "$ROOT_DIR" && cargo test --test tls13 --no-default-features --features "$FEATURES" --no-run -q) || die "test build failed"
fi

rm -rf "$WORK_DIR"
mkdir -p "$WORK_DIR"

if [ -n "${AEROSPIKE_FEATURES_FILE:-}" ]; then
	FEATURES_CONF="$(cd "$(dirname "$AEROSPIKE_FEATURES_FILE")" && pwd)/$(basename "$AEROSPIKE_FEATURES_FILE")"
else
	FEATURES_CONF="$WORK_DIR/features.conf"
	printf '%s\n' "$AEROSPIKE_FEATURES_CONTENT" > "$FEATURES_CONF"
	chmod 644 "$FEATURES_CONF"
fi

# A certificate signed by the run's CA: file stem, subject CN, extensions.
gen_cert() {
	local dir="$1" stem="$2" cn="$3" ext="$4"

	printf '[v3_req]\n%s\n' "$ext" > "$dir/$stem.ext"
	openssl req -newkey rsa:2048 -nodes \
		-keyout "$dir/$stem.key" -out "$dir/$stem.csr" \
		-subj "/CN=$cn" 2>/dev/null
	openssl x509 -req -in "$dir/$stem.csr" \
		-CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial \
		-out "$dir/$stem.crt" -days 365 -extensions v3_req -extfile "$dir/$stem.ext" 2>/dev/null
	rm -f "$dir/$stem.csr" "$dir/$stem.ext"
}

gen_certs() {
	local dir="$1"

	openssl req -x509 -newkey rsa:2048 -nodes \
		-keyout "$dir/ca.key" -out "$dir/ca.crt" -days 365 \
		-subj "/CN=Aerospike-Server-Test-CA" 2>/dev/null
	gen_cert "$dir" server "$TLS_NAME" "subjectAltName = DNS:$TLS_NAME"
	# `client` is the one the test blacklists; `checker` stays accepted.
	gen_cert "$dir" client tls13-client "extendedKeyUsage = clientAuth"
	gen_cert "$dir" checker tls13-checker "extendedKeyUsage = clientAuth"
	rm -f "$dir"/*.srl
	printf '# serial numbers of refused client certificates\n' > "$dir/blacklist.txt"
	chmod 644 "$dir"/*
}

write_conf() {
	local dir="$1" protocols="$2"
	cat > "$dir/aerospike.conf" <<EOF
service {
    feature-key-file /etc/aerospike/features.conf
    cluster-name docker
    proto-fd-max 15000
    tls-refresh-period 1
}

logging {
    console {
        context any info
    }
}

network {
    tls $TLS_NAME {
        cert-file /etc/aerospike/tls/server.crt
        key-file  /etc/aerospike/tls/server.key
        ca-file   /etc/aerospike/tls/ca.crt
        protocols $protocols
        cert-blacklist /etc/aerospike/tls/blacklist.txt
    }
    service {
        address any
        port 3000
        tls-port 4333
        tls-authenticate-client any
        tls-name $TLS_NAME
    }
    heartbeat {
        mode mesh
        port 3002
    }
    fabric {
        port 3001
    }
}

namespace test {
    replication-factor 1
    storage-engine memory {
        data-size 1G
    }
}
EOF
}

wait_ready() {
	local name="$1"
	local i

	for i in $(seq 1 60); do
		if [ "$("$ENGINE" inspect -f '{{.State.Running}}' "$name" 2>/dev/null)" != "true" ]; then
			"$ENGINE" logs "$name" 2>&1 | tail -30 >&2
			die "container $name exited"
		fi
		# Either line shows a node that serves its namespace. The first may
		# be missing: a log driver that limits its rate (journald) drops the
		# lines of a start that follows the flood of the run before it.
		if "$ENGINE" logs "$name" 2>&1 | grep -E "rebalanced:|migrations: complete" >/dev/null; then
			sleep 1
			return 0
		fi
		sleep 1
	done
	"$ENGINE" logs "$name" 2>&1 | tail -30 >&2
	die "container $name not ready after 60s"
}

SUMMARY=()
FAILED=0

for r in "${RUNS[@]}"; do
	IFS='|' read -r name protocols <<< "$r"
	dir="$WORK_DIR/$name"
	mkdir -p "$dir"

	gen_certs "$dir"
	write_conf "$dir" "$protocols"
	serial="$(openssl x509 -in "$dir/client.crt" -noout -serial | cut -d= -f2)"

	echo
	echo "=== RUN $name (server protocols $protocols)"

	container="$PREFIX-$name"
	"$ENGINE" run -d --name "$container" -p "127.0.0.1:$PORT:4333" --ulimit nofile=15000 \
		-v "$dir:/etc/aerospike/tls:ro" \
		-v "$FEATURES_CONF:/etc/aerospike/features.conf:ro" \
		--entrypoint asd "$AEROSPIKE_IMAGE" --foreground --config-file /etc/aerospike/tls/aerospike.conf >/dev/null
	STARTED+=("$container")
	wait_ready "$container"

	# The test that blacklists the client certificate goes last.
	for filter in "default_settings a_client_limited" "a_rejected_certificate"; do
		log="$dir/test-${filter%% *}.log"
		set +e
		# shellcheck disable=SC2086
		(cd "$ROOT_DIR" && TLS13_SERVER="$protocols" TLS13_DIR="$dir" TLS13_CLIENT_SERIAL="$serial" \
			TLS13_NAME="$TLS_NAME" TLS13_HOST=127.0.0.1 TLS13_PORT="$PORT" TLS13_NAMESPACE=test \
			cargo test --test tls13 --no-default-features --features "$FEATURES" -q -- --nocapture --test-threads 1 $filter) > "$log" 2>&1
		rc=$?
		set -e

		grep -E "TLS13-RESULT|TLS13-SAMPLE|TLS13-SKIP" "$log" | sed 's/^/  /' || true
		grep -E "^test result:" "$log" | tail -1 | sed 's/^/  /' || echo "  no 'test result' line"
		grep -E "panicked at|assertion" "$log" | head -5 | sed 's/^/  /' || true
		if [ "$rc" -eq 0 ]; then
			status=PASS
		else
			status=FAIL
			FAILED=$((FAILED + 1))
		fi
		SUMMARY+=("$(printf '%-8s %-20s %-24s %s' "$name" "$protocols" "${filter%% *}" "$status")")
	done

	"$ENGINE" logs "$container" 2>&1 | grep -ci "blacklist" | sed 's/^/  server log lines naming the blacklist: /' || true
	remove "$container"
done

# R17: no more commands fail over TLS 1.3 than in the same test over TLS 1.2.
# The workers of the burst are paced, so the two runs attempt about as many
# writes; a tenth more failures is taken for noise.
failed_in() {
	sed -n 's/.*check=R17 .* failed=\([0-9]*\) .*/\1/p' "$WORK_DIR/$1/test-a_rejected_certificate.log" 2>/dev/null | tail -1 || true
}
f13="$(failed_in tls13)"
f12="$(failed_in tls12)"
if [ -n "$f13" ] && [ -n "$f12" ]; then
	if [ "$f13" -le $((f12 + f12 / 10 + 10)) ]; then
		status=PASS
	else
		status=FAIL
		FAILED=$((FAILED + 1))
	fi
	echo
	echo "R17 failed commands: TLS 1.3 $f13, TLS 1.2 $f12: $status"
	SUMMARY+=("$(printf '%-8s %-20s %-24s %s' "-" "TLSv1.3 vs TLSv1.2" "failed commands" "$status")")
else
	echo
	echo "R17 failed commands: not compared (needs the runs tls13 and tls12)"
fi

echo
echo "=== SUMMARY (run, server protocols, tests, status)"
for s in "${SUMMARY[@]}"; do
	echo "$s"
done
echo "failed: $FAILED"

[ $FAILED -eq 0 ]
