#!/usr/bin/env bash
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
work=$(mktemp -d /tmp/rq-demo-XXXXXX)
declare -A pids
cleanup() {
  local code=$?
  trap - EXIT
  for id in "${!pids[@]}"; do stop "$id" || true; done
  if [[ "$code" != 0 ]]; then
    for log in "$work"/*.log; do echo "== $log =="; tail -20 "$log" || true; done
  fi
  rm -rf -- "$work"
  exit "$code"
}
trap cleanup EXIT
if [[ $# -ge 1 ]]; then
  binary=$(realpath "$1")
else
  binary="$work/routequill"
  (cd "$root" && go build -trimpath -o "$binary" ./converge/cmd/routequill)
fi
evidence=${2:-"$work/evidence"}
mkdir -p "$evidence"
topology="$root/examples/diamond-v1.json"
wire="$work/wire"
statebase="$work"

start() {
  local id="$1"
  "$binary" serve -config "$topology" -router "$id" -fabric "$wire" -state "$statebase/$id" >>"$work/$id.log" 2>&1 &
  pids["$id"]=$!
}
stop() {
  local id="$1"
  if [[ -v "pids[$id]" ]]; then
    kill -TERM "${pids[$id]}" 2>/dev/null || true
    wait "${pids[$id]}"
    unset 'pids[$id]'
  fi
}
ctl() {
  local id="$1"
  shift
  "$binary" ctl -router "$id" -fabric "$wire" "$@"
}
lab() {
  "$binary" lab -config "$topology" -fabric "$wire" -timeout 10s -poll 100ms "$@"
}
wait_for_path() {
  local expected="$1"
  for i in {1..80}; do
    if ctl A path D 2>/dev/null | python3 -c 'import json,sys; p=json.load(sys.stdin)["path"]; assert sorted(p.get("first_hops", []))==list(sys.argv[1])' "$expected" >/dev/null 2>&1; then return; fi
    sleep 0.05
  done
  echo "path to D did not converge to $expected" >&2
  return 1
}
assert_trace() {
  python3 - "$@" <<'PY'
import json, sys
path, outcome, terminal, *expected = sys.argv[1:]
with open(path) as stream:
    value = json.load(stream)
actual = [item['router'] for item in value['hops']]
assert value['result'] == outcome, value
assert value['terminal'] == terminal, value
assert actual == expected, value
print(f"{value['result']}: {' -> '.join(actual)}; generations: " +
      ','.join(str(hop['decision']['generation']) for hop in value['hops']))
PY
}
make_case() {
  python3 - "$work/case-v1.json" <<'PY'
import hashlib, ipaddress, json, struct, sys
net = "198.51.100.0/24"
order = sorted("BC", key=lambda hop: hashlib.sha256(f"{net}/{hop}".encode()).digest())
src, dst = ipaddress.ip_address("192.0.2.10"), ipaddress.ip_address("198.51.100.7")
ports = {}
for port in range(12000, 12064):
    key = bytes([4])+src.packed+bytes([4])+dst.packed+struct.pack("!HHB",port,33434,17)
    h = int.from_bytes(hashlib.sha256(key).digest()[:8],"big")
    ports.setdefault(order[h % 2], port)
assert len(ports)==2
cases = []
for hop in "BC":
    cases.append({"name":f"via-{hop}","start":"A","limit":8,"outcome":"delivered",
                  "terminal":"D","first_hop":hop,
                  "flow":{"source":str(src),"destination":str(dst),"source_port":ports[hop],
                          "destination_port":33434,"protocol":17}})
with open(sys.argv[1], "w") as f:
    json.dump({"version":1,"probes":cases},f)
PY
}

for id in A B C D; do start "$id"; done
echo '== initial diamond SPF and independent ECMP representatives =='
wait_for_path BC
lab await > "$evidence/initial-settled.json"
ctl A path D > "$evidence/initial-spf.json"
ctl A origins > "$evidence/initial-origins.json"
make_case
lab verify "$work/case-v1.json" > "$evidence/initial-ecmp.json"
cp "$work/case-v1.json" "$evidence/case-v1.json"
python3 - "$evidence/initial-ecmp.json" <<'PY'
import json, sys
v=json.load(open(sys.argv[1]))
assert v["passed"]
for r in v["results"]:
    print(r["name"], ">".join(h["router"] for h in r["trace"]["hops"]))
PY
ctl A fib > "$evidence/initial-fib-v1.json"
ctl A probe 2001:db8:5::7 > "$evidence/ipv6-probe.json"
python3 - "$evidence/ipv6-probe.json" <<'PY'
import json,sys
t=json.load(open(sys.argv[1]))
assert t["result"]=="delivered" and t["terminal"]=="D"
print("IPv6 delivered",t["flow"]["destination"])
PY
echo '== remove B–D and check alternate path =='
lab run "$root/examples/disable-branch-v1.json" > "$evidence/link-change.json"
wait_for_path C
lab await > "$evidence/link-down-settled.json"
ctl A probe 198.51.100.7 > "$evidence/link-down-probe.json"
assert_trace "$evidence/link-down-probe.json" delivered D A C D

echo '== withdraw the more specific prefix and fall back to /16 =='
ctl D withdraw 198.51.100.0/24 > "$evidence/withdraw.json"
for retry in {1..80}; do
  ctl A lookup 198.51.100.7 > "$work/current-lpm.json"
  if python3 -c 'import json,sys; assert json.load(open(sys.argv[1]))["prefix"] == "198.51.0.0/16"' "$work/current-lpm.json" 2>/dev/null; then
    break
  fi
  sleep 0.05
done
ctl A probe 198.51.100.7 > "$evidence/fallback-probe.json"
assert_trace "$evidence/fallback-probe.json" delivered B A B

echo '== reopen the router from the confirmed journal and FIB =='
stop A
"$binary" inspect journal "$work/A/events-v1.jsonl" > "$evidence/before-restart-checkpoint.json"
"$binary" inspect fib "$work/A/fib-v1.json" > "$evidence/before-restart-fib-v1.json"
"$binary" inspect state "$work/A" > "$evidence/before-restart-state.json"
"$binary" inspect compare "$evidence/initial-fib-v1.json" "$work/A/fib-v1.json" 10 > "$evidence/fib-diff.json"
start A
wait_for_path C
lab await > "$evidence/reopened-settled.json"
ctl A status > "$evidence/reopened-status.json"
ctl A probe 198.51.100.7 > "$evidence/reopened-probe.json"
assert_trace "$evidence/reopened-probe.json" delivered B A B
python3 - "$evidence/reopened-status.json" <<'PY'
import json,sys
s=json.load(open(sys.argv[1]))
assert s["incarnation"]==2 and s["installed"]["generation"]>1
print("reopened incarnation",s["incarnation"],"FIB generation",s["installed"]["generation"])
PY
for id in A B C D; do stop "$id"; done
cp "$work/A/events-v1.jsonl" "$evidence/events-v1.jsonl"
cp "$work/A/checkpoint-v1.json" "$evidence/checkpoint-v1.json"
cp "$work/A/fib-v1.json" "$evidence/fib-v1.json"
cp "$work/A/local-v1.json" "$evidence/local-v1.json"
"$binary" inspect timeline "$work/A/events-v1.jsonl" 1 10 > "$evidence/timeline.json"
"$binary" inspect state "$work/A" > "$evidence/confirmed-state.json"

echo '== parallel links: distinct adjacencies, fail over on close =='
topology="$root/examples/parallel-links-v1.json"
wire="$work/wire-parallel"
statebase="$work/parallel"
for id in A B; do start "$id"; done
lab await > "$evidence/parallel-settled.json"
ctl A graph > "$evidence/parallel-graph.json"
python3 - "$evidence/parallel-graph.json" <<'PY'
import json,sys
g=json.load(open(sys.argv[1]))
links=[e["link"] for e in g["edges"] if e["from"]=="A" and e["to"]=="B"]
assert sorted(links)==["l1","l2"], links
print("parallel A→B edges:", ",".join(sorted(links)))
PY
# Find a flow that prefers l1, then close l1 and confirm delivery on l2.
port=$(python3 - <<'PY'
import hashlib, struct, ipaddress
order=sorted([("B","l1"),("B","l2")], key=lambda e: hashlib.sha256(f"198.51.100.0/24/{e[0]}/{e[1]}".encode()).digest())
src,dst=ipaddress.ip_address("192.0.2.10"),ipaddress.ip_address("198.51.100.7")
for sport in range(12000,12064):
    b=bytes([4])+src.packed+bytes([4])+dst.packed+struct.pack("!HHB",sport,33434,17)
    if order[int.from_bytes(hashlib.sha256(b).digest()[:8],"big")%2][1]=="l1":
        print(sport); break
PY
)
ctl A lookup 198.51.100.7 "$port" > "$evidence/parallel-lookup-before.json"
ctl A probe 198.51.100.7 "$port" > "$evidence/parallel-probe-before.json"
assert_trace "$evidence/parallel-probe-before.json" delivered B A B
ctl A link B down l1 > "$evidence/parallel-close.json"
lab await > "$evidence/parallel-closed-settled.json"
ctl A probe 198.51.100.7 "$port" > "$evidence/parallel-probe-after.json"
assert_trace "$evidence/parallel-probe-after.json" delivered B A B
python3 - "$evidence/parallel-probe-before.json" "$evidence/parallel-probe-after.json" <<'PY'
import json,sys
b=json.load(open(sys.argv[1]))["hops"][0]["decision"]
a=json.load(open(sys.argv[2]))["hops"][0]["decision"]
assert b["next_link"]=="l1" and a["next_link"]=="l2", (b,a)
print("flow moved from",b["next_link"],"to",a["next_link"],"after closing l1")
PY
for id in A B; do stop "$id"; done
echo 'RouteQuill demo passed'
