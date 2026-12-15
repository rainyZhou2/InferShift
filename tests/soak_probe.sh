#!/bin/sh
# Each package reads its fixtures relative to its own directory.
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
test -x "$ETCD_BIN"
check_suite() {
    cd "$root/internal/$1"
    results=$("$root/bin/$1.test" -test.count=1 -test.timeout="$2" -test.run "$3" -test.v)
    printf '%s\n' "$results"
    # Missing tests must never count as successful probes.
    test "$(printf '%s\n' "$results" | grep -c '^--- PASS: TestAtomic')" = "$4"
}
check_suite control 8s '^TestAtomic(AllOrNone|Lifecycle|RenewNeedsReadback|WideGroup|StaleShare|ShareChangeFreezesActiveGroup|ProofAndIntentDrift)$' 7
check_suite application 3s '^TestAtomicManagedDelivery$' 1
test "$(printf '%s\n' "$results" | grep -c 'managed-follow-completions 3$')" = 1
check_suite edge 5s '^TestAtomicTLSChain$' 1
