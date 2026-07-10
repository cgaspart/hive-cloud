# Research — Decentralized multi-server Hive Cloud: discovery & redundancy

_Date: 2026-07-10. Deep-research run: 27 sources, 128 claims extracted, 74/75 verified claims confirmed (1 refuted). Primary sources dominate (IPFS specs, HyParView/PlumTree/Gossipico papers, OceanStore, churn studies)._

## Question

In a decentralized, permissionless, gossip-based P2P storage network, what is the best-proven way to do (1) content/holder discovery and (2) redundancy/replication accounting, with no central coordinator, at scale — given Hive Cloud's constraints (storage in volatile browser RAM, everything relayed through WebSocket servers, 1 MiB chunks keyed by SHA-256+index, sessions that vanish in seconds)?

## Findings

### 1. Content/holder discovery: flooding is dead, structured DHT wins
- Flooding does not scale and is DoS-vulnerable (one node floods the whole network by requesting a nonexistent resource). Gnutella abandoned pure flooding in v0.6 for query routing. Only merit: completeness.
- Kademlia (structured DHT) gives O(log N) lookups, proven in production (BitTorrent Mainline, IPFS, Ethereum, I2P). On live IPFS, 99% of lookups complete in < 18 hops.
- The DHT stores **provider records** — pointers (CID → peer IDs) on the k=20 XOR-closest peers — never the content itself.
- Sources: specs.ipfs.tech/routing/kad-dht, en.wikipedia.org/wiki/Kademlia, rfc-gnutella QRP, en.wikipedia.org/wiki/Query_flooding, book.systemsapproach.org overlays.

### 2. The DHT trap: the *publish* path is the bottleneck, not lookup
- Provider records are soft-state: republish (~22h) before expiry (48h).
- A "provide" op takes 10-20s and frequently times out; seeding all segments of a large file took 10-14 min (~50x over deadline); the seeder's ~250-300 routing-table neighbours get overwhelmed.
- Consequence: Cloudflare and Pinata moved most content off the DHT for publishing.
- Sources: ipshipyard.com 2025-dht-provide-sweep, blog.ipfs.tech 2020 dht-deep-dive, docs.ipfs.tech/concepts/ipni, github.com/ipfs/kubo/issues/9389.

### 3. Churn is the real limiting factor here
- DHTs tolerate churn *only* with periodic (not reactive) recovery — reactive repair causes congestion collapse.
- IPFS churn is already "problematic": 80-87% of sessions < 8h, median uptime as low as 24 min. Kademlia still assumes relatively stable nodes (k-buckets favour long-lived peers).
- Hive Cloud browser tabs vanish in **seconds** — an order of magnitude worse. **Therefore browser clients cannot be DHT nodes.**
- Sources: usenix handling-churn-dht, arxiv 2208.05877, arxiv 2402.09993.

### 4. Redundancy accounting: make it implicit, don't count globally
- Only two mechanisms exist: replication vs erasure coding.
- Kademlia's model: redundancy is **implicit in fixed k** (k=20 copies), not a network-wide count — sidesteps the expensive counting problem.
- Erasure coding (Reed-Solomon, Storj): far better durability per stored byte (k=16/n=32 = 2x expansion beats 10x replication) BUT k-fold repair bandwidth, multi-node reads, CPU. Wins for cold/archival at large scale — not hot, relayed, tiny-session data.
- If a real global count is needed: HyperLogLog (mergeable sketches, ~12 KB for billions, gossip-aggregatable, 1-2% error) or Gossipico (O(log N), survives 75% churn, handles partition/merge). Avoid averaging-based gossip counting (the 1/N trick): breaks on merge/split and needs an initiator.
- Sources: oceanstore erasure_iptps, storj.dev file-redundancy, cs.cornell Silberstein14Lazy, cs.unibo aggregation-tocs, HLL/HyperLogLog explainer, dl.ifip Gossipico.

### 5. Membership/dissemination: proven combo HyParView + PlumTree
- HyParView: small active view (~log N) + passive backup view; recovers from 90% failure in ~4 rounds; TCP as failure detector.
- PlumTree: eager push on emergent spanning tree + lazy IHAVE announcements elsewhere; relative message redundancy → 0; self-heals via GRAFT/PRUNE; survives 80% failure.
- Push-pull membership is mandatory (push-only/pull-only can partition).
- Sources: asc.di.fct.unl.pt HyParView (dsn07-leitao), academia.edu Epidemic Broadcast Trees, academia.edu gossip-based peer sampling.

## Recommendation for Hive Cloud

Servers and clients have opposite churn profiles → two distinct layers:

| Layer | Role | Technique |
|---|---|---|
| Servers (few, stable) | form the overlay, route | gossip membership (HyParView-lite) + local index of their clients' chunks |
| Clients (browsers, ephemeral) | raw storage only | NOT routing nodes — attached to one server |

### Migration path
1. **Now** — stopgap: `fly scale count 1`.
2. **Stage 1** — server overlay: bootstrap+gossip membership; each server keeps a local index `chunkId → local client count` (already has per-connection `hasChunks`).
3. **Stage 2** — cross-server discovery: while servers are few, flooding-with-query-id-dedup (PlumTree-style) suffices; each server answers its LOCAL count; sum them. Move to structured routing (DHT among servers) only when server count grows large.
4. **Stage 3** — redundancy: keep the current per-chunk loop but "holders" = summed local counts from Stage 2. Implicit target-k redundancy, no fragile global counter.
5. **North star (separate project)** — erasure coding for durability + client-to-client WebRTC to break the relay bottleneck + structured DHT among servers at thousand-server scale.

### Avoid (with evidence)
- Browser clients as DHT nodes (churn far exceeds even IPFS's problematic levels).
- Permanent flooding (DoS, doesn't scale) — OK only transitionally with dedup.
- Reactive failure recovery (congestion collapse) — use periodic.
- Averaging-based gossip counting (breaks on merge/split).
- Putting chunks in the DHT (pointers only).
- Erasure coding now (k-fold repair bandwidth + read complexity is wrong for hot, relayed, short-session data).
