#!/bin/sh
# kani.sh [harness...]: run the Kani proofs of the client (all of them, or the ones named), one at a time,
# each stopped after KANI_TIMEOUT seconds (default 600) or when the solver holds more than KANI_MEM_GB of
# memory (default 10). A solver out of memory swaps first and fills the disk: keep the limit.
#
# Needs Kani: cargo install --locked kani-verifier && cargo kani setup
cd "$(dirname "$0")/../../aerospike-core" || exit 1
gb=${KANI_MEM_GB:-10}; to=${KANI_TIMEOUT:-600}; out=${KANI_OUT:-${TMPDIR:-/tmp}/kani}
mkdir -p "$out"
if [ $# -gt 0 ]; then
	harnesses="$*"
else
	harnesses=$(grep -rh -A3 '#\[kani::proof\]' src | sed -n 's/^ *fn \([a-z0-9_]*\)().*/\1/p')
fi
failed=0
for h in $harnesses; do
	cargo kani -p aerospike-core --no-default-features --features serialization,rt-tokio \
		--harness "$h" > "$out/$h.out" 2>&1 &
	pid=$!; start=$(date +%s); why=""
	while kill -0 $pid 2>/dev/null; do
		sleep 1
		for c in $(pgrep -x cbmc); do
			rss=$(ps -o rss= -p "$c" 2>/dev/null | tr -d ' ')
			[ -n "$rss" ] && [ "$rss" -gt $(( gb * 1048576 )) ] && { kill -9 "$c"; why="STOPPED: more than $gb GB"; }
		done
		[ $(( $(date +%s) - start )) -gt "$to" ] && { pkill -9 -x cbmc; kill $pid 2>/dev/null; why="STOPPED: longer than $to s"; }
	done
	verdict=${why:-$(grep -E '^VERIFICATION' "$out/$h.out" | sed 's/VERIFICATION:- //')}
	time=$(sed -n 's/^Verification Time: \([0-9.]*\).*/\1/p' "$out/$h.out")
	printf '%-62s %-12s %ss\n' "$h" "${verdict:-NO RESULT}" "${time:--}"
	[ "$verdict" = SUCCESSFUL ] || failed=1
done
exit $failed
