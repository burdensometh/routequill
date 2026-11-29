# RouteQuill

RouteQuill is a Linux userspace link-state router for a topology you own. Each process owns its adjacency sessions, link-state database, shortest paths and installed forwarding table. Control-plane messages and actual test payloads travel over Unix sockets in a private fabric directory. A probe is looked up independently at every hop and is delivered only when it reaches a router with a matching local endpoint. All examples use documentation IP ranges as logical addresses.

## Build and demonstrate

Use Go 1.23 or newer, Bash and Python 3.

```sh
mkdir -p bin
go build -trimpath -o bin/routequill ./converge/cmd/routequill
bash scripts/demo.sh bin/routequill ./var/demo-evidence
```

The demonstration starts four independent nodes in a fresh temporary topology. A initially has equal-cost paths through B and C to D. An independent hash calculation selects two flow representatives. The demo then disables B–D, proves delivery via C, withdraws a more specific prefix to demonstrate longest-prefix fall-through, and restarts A with its original persistent directory. It saves the actual traces, confirmed journal, v1 FIB and checkpoint under the evidence directory. It also checks IPv6 delivery and lists a shortest path witness for each initial first hop.

## Run your own local fixture

Prepare a v1 topology like `examples/diamond-v1.json`. Each configured neighbor pair has two independently weighted directions. The same topology file identifies configured peers across routers. Select a short, private path for the fabric.

```sh
bin/routequill check -config examples/diamond-v1.json
bin/routequill serve -config examples/diamond-v1.json -router A -fabric /tmp/rq-lab -state ./var/A
```

Start B, C and D in separate processes using their own state directories and the same fabric directory. Controls use each node's local Unix socket.

```sh
bin/routequill lab -config examples/diamond-v1.json -fabric /tmp/rq-lab await
bin/routequill ctl -fabric /tmp/rq-lab -router A status
bin/routequill ctl -fabric /tmp/rq-lab -router A path D
bin/routequill ctl -fabric /tmp/rq-lab -router A prefix 198.51.100.0/24
bin/routequill ctl -fabric /tmp/rq-lab -router A lookup 198.51.100.7
bin/routequill ctl -fabric /tmp/rq-lab -router A probe 198.51.100.7 12010
bin/routequill ctl -fabric /tmp/rq-lab -router B link D down
bin/routequill ctl -fabric /tmp/rq-lab -router B link D cost 35
bin/routequill ctl -fabric /tmp/rq-lab -router B link D up
bin/routequill ctl -fabric /tmp/rq-lab -router D withdraw 198.51.100.0/24
bin/routequill ctl -fabric /tmp/rq-lab -router D announce 198.51.100.0/24 2
```

`graph` displays accepted topology, `origins` shows per-origin watermarks and session synchronization counts, and `fib` outputs the installed v1 image. `lookup` performs only the local choice. `probe` sends a test payload and receives a terminal trace. A successful trace contains the actual router IDs, matching prefixes, FIB generations and a payload digest. A terminal trace can also report missing routes, unavailable links, a missing local endpoint or an exhausted hop limit. A caller timeout means the caller did not receive a terminal response.

A `lab await` result requires all configured members to have active source vectors, locally installed views and the same graph and prefix contents for consecutive observations. Individual metadata revisions may continue to advance as neighbors refresh. `lab verify FILE` reads a v1 set of explicit flow expectations. `lab run FILE` accepts a v1 ordered scenario whose steps apply local changes, wait for convergence or run such expectations. A failed step reports the completed prefix of the scenario. Local operations are intentional durable changes, so start a fresh state directory for a repeatable run. `ctl verify FILE` checks only one node's specified flows and records its most recent result.

`examples/disable-branch-v1.json` runs the link-down step against a fresh diamond. `examples/state-v1/` contains a captured v1 sample from a complete diamond run, ready for `inspect state` and journal replay.

## Batch source journal

Several source events can be confirmed together on a stopped node's state directory. The document carries one identity shared by every member:

```sh
bin/routequill batch apply batch-v2.json -state ./var/A
bin/routequill batch journal -state ./var/A
bin/routequill batch audit -state ./var/A 14 15
bin/routequill batch mark -state ./var/A pilot
```

A document is `{"version":2,"batch_id":"...","observed_at":"...","events":[...]}`; each event is an `apply` with an envelope or an `expire` with a member list. `observed_at` supplies a clock for events that omit one. `batch apply` claims the same state lock as `serve`, so a running node's files are never touched. `batch journal` lists confirmed identities and their digests, `batch audit` reports each member with its index and position, and `batch mark` tests one identity. A v1-only directory is upgraded on first open at the same byte watermark; the original v1 files are read, not rewritten. An implicit single event keeps the v1 record shape, so existing state stays byte-identical until a batch is actually submitted.

## Route and compatibility contracts

- A greeting updates a configured local neighbor session, and older incarnations or duplicate greetings do not extend it. Relayed advertisements identify the session of their immediate sender. A source publishes a complete adjacency and prefix set indexed by its own incarnation and sequence. Duplicate contents do not create another revision at that version. Source rotation and expiry retain high watermarks, so a delayed old advertisement cannot resurrect a route.
- A graph edge exists only after both live origins claim the neighbor pair. Costs remain directed. SPF uses positive costs and keeps all equal-cost predecessor and first-hop relations. Prefix selection compares path cost plus announcement cost within the same graph view, preferring an exact local origin. Longer prefixes win during lookup. A deterministic v1 order and flow hash select a next hop from each installed ECMP vector.
- A node calculates on a pinned graph. An obsolete result cannot publish for a newer input. FIB publication atomically replaces a complete durable image, then exposes it to readers. Each probe hop uses one installed snapshot. Other routers may still be on different generations during convergence.
- Persistent input consists of `local-v1.json` for persistent local operations and incarnation, `events-v1.jsonl` for accepted/expired source events, and `checkpoint-v1.json` for the confirmed byte/index boundary and high-water vector. `fib-v1.json` holds a complete installed image, route differences, prefix groups and digest. On startup the node recovers the confirmed prefix and removes an unconfirmed tail before accepting new events.
- The source journal is batch-capable without a separate file. Confirmed v1 records stay at their original byte offsets and keep their source versions and results; new explicit batches append `version: 2` records in the same file, and the checkpoint version advances only when the first v2 record is confirmed. An implicit single event still writes the frozen v1 record shape, so an untouched directory remains byte-identical. `ReplayV1`, `ReplayV2` and `Replay` all read both shapes.
- A v2 record carries a batch identity (`batch_id`), an ordered `events` array and a digest over both. Confirming a batch is one journal write, one fsync and one checkpoint replacement, so an interrupted append leaves an unconfirmed tail that recovery removes entirely; every member of the batch stays invisible until the checkpoint advances. Re-submitting the same identity with the same contents returns `duplicate` with `already_confirmed` and writes nothing; reusing the identity with different contents is refused with `ErrBatchConflict`. Because the identity is verified by replay, a stopped node can be asked which batches are confirmed without changing a byte.
- `inspect state DIR` reads a stopped node's v1 files and checks that its FIB links to an actual confirmed source view. `inspect journal FILE` verifies an exact event log. `inspect timeline JOURNAL FROM THROUGH` shows source revisions and resulting edge changes. Each audited event reports its global index, batch identity, one-based position within the batch and the resulting revision, so every member of a batch is individually locatable. `inspect compare OLD NEW` distinguishes forwarding changes from a new source view for images of the same router.

## Packages

| Package | Entry points |
| --- | --- |
| `neighbor` | `Load`, `ReceiveHello`, `AdvanceTime`, `OpenFabric` manage local config, sessions and framed Unix datagrams |
| `lsdb` | `ApplyOrigin`, `Expire`, `Snapshot`, `ReplayV1` implement confirmed source state and immutable graph views |
| `spf` | `Calculate`, `ExplainPath`, `ExplainProof` implement shortest paths and ECMP evidence |
| `route` | `Select`, `ExplainPrefix` implement prefix selection independently of the installed table |
| `fib` | `BuildPlan`, `Commit`, `Restore`, `Lookup` implement persistent forwarding and read-side matching |
| `probe` | `ForwardOne`, `Send`, `Check` implement actual test forwarding and observation |
| `converge` | `Open`, `Run`, `OnEvent`, `Reconcile`, `Verify` coordinate state and expose local control |

## Native checks and baselines

```sh
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
go test -run '^$' -bench 'Benchmark(SparseEdgeRevision|PrefixBurst|MaskedLookup)$' -benchtime=1x -benchmem ./...
```

Tests compare SPF against simple path enumeration and longest-prefix lookup against a slow mask scan. Controlled hooks pause before journal confirmation, FIB replacement, after FIB replacement, before a topology calculation and at a probe's forwarding boundary. The benchmark workloads include a 1,024-router sparse graph, 100,000 prefixes with a 64-prefix metric revision, and mixed-family masked lookups against a 100,001-entry table.
