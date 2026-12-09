#!/bin/sh
# loom.sh [filter]: run the loom tests of the client (every interleaving of a few threads). They are the
# tests named loom_*, built with --cfg aerospike_loom into a target directory of their own, so that a
# normal build is not rebuilt.
cd "$(dirname "$0")/../../aerospike-core" || exit 1
RUSTFLAGS="--cfg aerospike_loom" cargo test -p aerospike-core --lib --release \
	--target-dir ../target/loom --no-default-features \
	--features serialization,rt-tokio,tls,dynamic-config -- "${1:-loom_}"
