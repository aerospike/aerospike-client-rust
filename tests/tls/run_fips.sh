#!/usr/bin/env bash
#
# FIPS 140-3 mode, against a real server.
#
# Generate a CA, a server certificate and two client certificates with
# openssl, start one Aerospike Enterprise container that has access control
# on and asks every client for a certificate, run the fips tests against it,
# then remove the container. Files live under target/fips and are
# regenerated on every run.
#
# The common name of a client certificate is the user it logs in as (PKI
# authentication): `admin`, the user every server starts with, and
# `fips-user`, which the test creates.
#
# The build needs CMake, Go and a C compiler: the `fips` feature compiles
# the AWS-LC FIPS module.
#
# Required environment:
#   AEROSPIKE_IMAGE             Enterprise server image
#   AEROSPIKE_FEATURES_FILE     feature-key file, or
#   AEROSPIKE_FEATURES_CONTENT  feature-key file content (e.g. from a CI secret)
# Optional environment:
#   FIPS_PORT                   host port mapped to the container TLS port 4333 (default 4633)
#   CONTAINER_ENGINE            docker (default) or podman
#
# Usage: tests/tls/run_fips.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
readonly ROOT_DIR
readonly WORK_DIR="$ROOT_DIR/target/fips"
readonly PORT="${FIPS_PORT:-4633}"
readonly CONTAINER="fips-$$"
readonly ENGINE="${CONTAINER_ENGINE:-docker}"
readonly FEATURES="async,serialization,rt-tokio,tls,fips"
readonly TLS_NAME="fips.example.com"
readonly READY_TIMEOUT_S=60

STARTED=0
FEATURES_CONF=""

die() {
	echo "ERROR: $*" >&2
	exit 2
}

require_command() {
	command -v "$1" >/dev/null 2>&1 || die "$1 not found"
}

check_environment() {
	require_command cargo
	require_command openssl
	require_command "$ENGINE"
	"$ENGINE" info >/dev/null 2>&1 || die "$ENGINE daemon not reachable"

	[ -n "${AEROSPIKE_IMAGE:-}" ] || die "AEROSPIKE_IMAGE is not set"
	if [ -n "${AEROSPIKE_FEATURES_FILE:-}" ]; then
		[ -z "${AEROSPIKE_FEATURES_CONTENT:-}" ] || die "set only one of AEROSPIKE_FEATURES_FILE and AEROSPIKE_FEATURES_CONTENT"
		[ -r "$AEROSPIKE_FEATURES_FILE" ] || die "AEROSPIKE_FEATURES_FILE '$AEROSPIKE_FEATURES_FILE' is not readable"
	elif [ -z "${AEROSPIKE_FEATURES_CONTENT:-}" ]; then
		die "AEROSPIKE_FEATURES_FILE or AEROSPIKE_FEATURES_CONTENT must be set"
	fi
}

cleanup() {
	[ "$STARTED" = 0 ] || "$ENGINE" rm -f "$CONTAINER" >/dev/null 2>&1 || true
	[ -z "${AEROSPIKE_FEATURES_CONTENT:-}" ] || rm -f "$WORK_DIR/features.conf"
}

# Runs openssl quietly and shows what it printed only when it fails.
quiet_openssl() {
	local output
	output="$(openssl "$@" 2>&1)" || die "openssl $1 failed: $output"
}

# The tests that need no server.
run_local_tests() {
	echo "Building the fips test"
	cargo test --test fips --no-default-features --features "$FEATURES" --no-run -q || die "test build failed"

	# The unit tests that need the FIPS module compiled in. The rest of the
	# unit suite is not run in this build: it builds TLS configs with no
	# provider named, which rustls refuses when two providers are compiled in.
	echo "Running the fips unit tests"
	cargo test -p aerospike-core --lib --no-default-features \
		--features serialization,rt-tokio,tls,discovery-aws,fips -q -- fips::tests discovery::aws || die "unit tests failed"
}

# Sets FEATURES_CONF to the absolute path of the feature-key file to mount.
write_features() {
	if [ -n "${AEROSPIKE_FEATURES_FILE:-}" ]; then
		FEATURES_CONF="$(cd "$(dirname "$AEROSPIKE_FEATURES_FILE")" && pwd)/$(basename "$AEROSPIKE_FEATURES_FILE")"
	else
		FEATURES_CONF="$WORK_DIR/features.conf"
		printf '%s\n' "$AEROSPIKE_FEATURES_CONTENT" > "$FEATURES_CONF"
		chmod 644 "$FEATURES_CONF"
	fi
}

# A certificate signed by the run's CA: file stem, subject CN, extensions.
gen_cert() {
	local stem="$1" cn="$2" ext="$3"

	printf '[v3_req]\n%s\n' "$ext" > "$WORK_DIR/$stem.ext"
	quiet_openssl req -newkey rsa:2048 -nodes \
		-keyout "$WORK_DIR/$stem.key" -out "$WORK_DIR/$stem.csr" \
		-subj "/CN=$cn"
	quiet_openssl x509 -req -in "$WORK_DIR/$stem.csr" \
		-CA "$WORK_DIR/ca.crt" -CAkey "$WORK_DIR/ca.key" -CAcreateserial \
		-out "$WORK_DIR/$stem.crt" -days 365 -extensions v3_req -extfile "$WORK_DIR/$stem.ext"
	rm -f "$WORK_DIR/$stem.csr" "$WORK_DIR/$stem.ext"
}

gen_certs() {
	quiet_openssl req -x509 -newkey rsa:2048 -nodes \
		-keyout "$WORK_DIR/ca.key" -out "$WORK_DIR/ca.crt" -days 365 \
		-subj "/CN=Aerospike-Server-Test-CA"
	gen_cert server "$TLS_NAME" "subjectAltName = DNS:$TLS_NAME"
	gen_cert admin admin "extendedKeyUsage = clientAuth"
	gen_cert fips-user fips-user "extendedKeyUsage = clientAuth"
	rm -f "$WORK_DIR"/*.srl
	# The server in the container reads them as another user.
	chmod 644 "$WORK_DIR"/*
}

write_conf() {
	cat > "$WORK_DIR/aerospike.conf" <<CONF
service {
    feature-key-file /etc/aerospike/features.conf
    cluster-name docker
    proto-fd-max 15000
}

logging {
    console {
        context any info
    }
}

security {
}

network {
    tls $TLS_NAME {
        cert-file /etc/aerospike/tls/server.crt
        key-file  /etc/aerospike/tls/server.key
        ca-file   /etc/aerospike/tls/ca.crt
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
CONF
}

start_server() {
	"$ENGINE" run -d --name "$CONTAINER" -p "127.0.0.1:$PORT:4333" --ulimit nofile=15000 \
		-v "$WORK_DIR:/etc/aerospike/tls:ro" \
		-v "$FEATURES_CONF:/etc/aerospike/features.conf:ro" \
		--entrypoint asd "$AEROSPIKE_IMAGE" --foreground --config-file /etc/aerospike/tls/aerospike.conf >/dev/null
	STARTED=1
}

# Shows the end of the server log, then stops the run.
die_with_server_log() {
	"$ENGINE" logs --tail 30 "$CONTAINER" >&2 || true
	die "$*"
}

wait_ready() {
	local running
	for _ in $(seq 1 "$READY_TIMEOUT_S"); do
		running="$("$ENGINE" inspect -f '{{.State.Running}}' "$CONTAINER" 2>/dev/null || true)"
		[ "$running" = "true" ] || die_with_server_log "container $CONTAINER exited"
		if "$ENGINE" logs "$CONTAINER" 2>&1 | grep -E "rebalanced:|migrations: complete" >/dev/null; then
			sleep 1
			return 0
		fi
		sleep 1
	done
	die_with_server_log "container $CONTAINER not ready after ${READY_TIMEOUT_S}s"
}

# The whole fips test binary against the server. Returns what cargo returned.
run_server_tests() {
	FIPS_DIR="$WORK_DIR" FIPS_NAME="$TLS_NAME" FIPS_HOST=127.0.0.1 FIPS_PORT="$PORT" FIPS_NAMESPACE=test \
		cargo test --test fips --no-default-features --features "$FEATURES" -- --nocapture --test-threads 1 2>&1 \
		| tee "$WORK_DIR/test.log"
}

main() {
	check_environment
	trap cleanup EXIT
	trap 'exit 130' INT TERM
	cd "$ROOT_DIR"

	run_local_tests

	rm -rf "$WORK_DIR"
	mkdir -p "$WORK_DIR"
	write_features
	gen_certs
	write_conf
	start_server
	wait_ready
	run_server_tests
}

main "$@"
