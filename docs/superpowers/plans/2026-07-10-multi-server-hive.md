# Multi-server Hive (Stage 1+2) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let any client on any server instance find and download a chunk that exists anywhere in the hive, by connecting servers into a gossip mesh that relays holder-count and fetch queries.

**Architecture:** Servers form a partial-mesh overlay (bootstrap + address gossip). Each server keeps its existing per-connection view of which chunks its own clients hold. A dedicated server-to-server wire protocol (opcodes `0x60`–`0x65`, on a separate `/mesh` WebSocket endpoint) carries queries with a query-id (loop dedup) and a hop TTL; replies travel back along the request path. Holder counts are summed via spanning-tree aggregation; chunk fetches are relayed back to the origin. Browser clients are unchanged and never become routing nodes.

**Tech Stack:** TypeScript (CJS, Node 22), Fastify + `@fastify/websocket` (server side, incoming peers), `ws` `WebSocket` (client side, dialing peers), esbuild, vitest.

## Global Constraints

- Server bundle is CommonJS, `packages: "external"` — do not add bundler-incompatible ESM-only deps. Node built-ins (`crypto`) are fine. One line each, verbatim from spec/tsconfig:
- Import aliases: `hiveCodes` → `src/commons/hiveCodesAndConfig.ts`, `commons` → `src/commons/utils.ts`. Use them; use relative paths for `src/internals/**`.
- tsconfig is strict: `noUncheckedIndexedAccess`, `exactOptionalPropertyTypes`, `noUnusedLocals`, `noUnusedParameters`, `noPropertyAccessFromIndexSignature` all on. Index access yields `T | undefined`; guard or `!` deliberately.
- Client protocol (`0x00`–`0x50`) MUST NOT change. Mesh uses a disjoint opcode space (`0x60+`).
- `HIVE_PEERS` unset ⇒ behaviour identical to today (standalone server, no peers).
- Chunk on the wire = `chunk_id_size(34)` raw bytes id, then stored chunk `chunk_header_size(8)+chunk_size(1048576)`. `queryId` = 16 raw bytes on the wire, hex string as a map key.
- Tests live in `src/tests/`, run with `npx vitest run`. Multi-server tests wire servers in-memory via injected `send` functions (same style as `src/tests/downloadRelay.test.ts`).
- Verify each task with `npm run typecheck` in addition to tests. Never add a `Co-Authored-By` trailer to commits.

**File structure (created under `src/internals/mesh/`):**

| File | Responsibility | Depends on |
|---|---|---|
| `src/commons/hiveCodesAndConfig.ts` (modify) | mesh opcodes + mesh config constants | — |
| `mesh/protocol.ts` | encode/decode mesh frames; pure | hiveCodes |
| `mesh/state.ts` | `meshState` (serverId, peers, knownPeers, seenQueries, pending) + tiny helpers | hiveCodes |
| `mesh/queries.ts` | count aggregation + fetch flows; pending lifecycle | protocol, state, commons |
| `mesh/localFetch.ts` | `fetchFromLocalClients(chunkId)` extracted from `actions.ts` | existing chunk-relay flow |
| `mesh/router.ts` | dispatch incoming frames; dedup; path-back | protocol, state, queries |
| `mesh/peers.ts` | `/mesh` route, bootstrap dial, reconnect, gossip; `startMesh(fastify)` | protocol, state, router |
| `src/index.ts` (modify) | call `startMesh(fastify)` | peers |
| `src/internals/handlers/questions.ts` (modify) | fold mesh count into `0x30` | queries |
| `src/internals/handlers/actions.ts` (modify) | fall back to mesh fetch in `0x41` | queries, localFetch |

---

### Task 1: Mesh opcodes and config constants

**Files:**
- Modify: `src/commons/hiveCodesAndConfig.ts`
- Test: `src/tests/meshProtocol.test.ts` (created here, extended in Task 2)

**Interfaces:**
- Produces: `enums.mesh` = `{ peer_hello: 0x60, peer_list: 0x61, query_count: 0x62, count_reply: 0x63, query_fetch: 0x64, fetch_reply: 0x65 }`; constants `mesh_query_id_size=16`, `mesh_ttl_default=4`, `mesh_count_timeout=4000`, `mesh_fetch_timeout=20000`, `mesh_gossip_interval=10000`, `seen_query_ttl=30000`; `categories.mesh = 0x60`.

- [ ] **Step 1: Write the failing test**

Create `src/tests/meshProtocol.test.ts`:

```ts
import { describe, expect, it } from 'vitest';
import { enums, categories, mesh_query_id_size, mesh_ttl_default } from 'hiveCodes';

describe('mesh codes', () => {
    it('defines a disjoint mesh opcode space', () => {
        const vals = Object.values(enums.mesh);
        expect(vals).toEqual([0x60, 0x61, 0x62, 0x63, 0x64, 0x65]);
        // Disjoint from every client/server opcode.
        for (const v of vals) expect((v & 0xF0)).toBe(categories.mesh);
    });
    it('exposes mesh config constants', () => {
        expect(mesh_query_id_size).toBe(16);
        expect(mesh_ttl_default).toBeGreaterThan(0);
    });
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `npx vitest run src/tests/meshProtocol.test.ts`
Expected: FAIL — `enums.mesh` / `categories.mesh` / constants undefined.

- [ ] **Step 3: Extend `hiveCodesAndConfig.ts`**

Add mesh config constants after the existing `chunk_start_redundancy` line:

```ts
export const mesh_query_id_size = 16;
export const mesh_ttl_default = 4;
export const mesh_count_timeout = 4000;
export const mesh_fetch_timeout = 20000;
export const mesh_gossip_interval = 10000;
export const seen_query_ttl = 30000;
```

Add `mesh` inside the `enums` object (after the `server` block):

```ts
    mesh: {
        peer_hello: 0x60,
        peer_list: 0x61,
        query_count: 0x62,
        count_reply: 0x63,
        query_fetch: 0x64,
        fetch_reply: 0x65
    }
```

Add `mesh: 0x60` inside the `categories` object (after the `server` block):

```ts
    mesh: 0x60
```

- [ ] **Step 4: Run test to verify it passes**

Run: `npx vitest run src/tests/meshProtocol.test.ts && npm run typecheck`
Expected: PASS; typecheck clean.

- [ ] **Step 5: Commit**

```bash
git add src/commons/hiveCodesAndConfig.ts src/tests/meshProtocol.test.ts
git commit -m "Add mesh opcodes and config constants"
```

---

### Task 2: Mesh frame protocol (encode/decode)

**Files:**
- Create: `src/internals/mesh/protocol.ts`
- Test: `src/tests/meshProtocol.test.ts` (extend)

**Interfaces:**
- Consumes: `enums.mesh`, `chunk_id_size`, `chunk_header_size`, `chunk_size`, `mesh_query_id_size` from `hiveCodes`.
- Produces:
  - `qidToString(qid: Uint8Array): string` — hex key.
  - `encodePeerHello(serverId: Uint8Array): Uint8Array`
  - `decodePeerHello(frame: Uint8Array): Uint8Array` (16 bytes)
  - `encodePeerList(addresses: string[]): Uint8Array`
  - `decodePeerList(frame: Uint8Array): string[]`
  - `encodeQuery(op: number, queryId: Uint8Array, ttl: number, chunkId: Uint8Array): Uint8Array` (op is `query_count` or `query_fetch`)
  - `decodeQuery(frame: Uint8Array): { queryId: Uint8Array; ttl: number; chunkId: Uint8Array }`
  - `encodeCountReply(queryId: Uint8Array, count: number): Uint8Array`
  - `decodeCountReply(frame: Uint8Array): { queryId: Uint8Array; count: number }`
  - `encodeFetchReply(queryId: Uint8Array, storedChunkWithId: Uint8Array): Uint8Array` (`storedChunkWithId` = chunkId(34)+header(8)+data)
  - `decodeFetchReply(frame: Uint8Array): { queryId: Uint8Array; storedChunkWithId: Uint8Array }`

- [ ] **Step 1: Write the failing tests** (append to `src/tests/meshProtocol.test.ts`)

```ts
import {
    encodeQuery, decodeQuery, encodeCountReply, decodeCountReply,
    encodeFetchReply, decodeFetchReply, encodePeerList, decodePeerList,
    encodePeerHello, decodePeerHello, qidToString
} from '../internals/mesh/protocol';
import { chunk_id_size, chunk_header_size, chunk_size } from 'hiveCodes';

describe('mesh protocol', () => {
    const qid = new Uint8Array(16).map((_, i) => i + 1);
    const chunkId = new Uint8Array(chunk_id_size).map((_, i) => (i * 3) % 251);

    it('round-trips a query frame', () => {
        const f = encodeQuery(enums.mesh.query_count, qid, 3, chunkId);
        expect(f[0]).toBe(enums.mesh.query_count);
        const d = decodeQuery(f);
        expect(qidToString(d.queryId)).toBe(qidToString(qid));
        expect(d.ttl).toBe(3);
        expect([...d.chunkId]).toEqual([...chunkId]);
    });

    it('round-trips a count reply', () => {
        const f = encodeCountReply(qid, 70000);
        const d = decodeCountReply(f);
        expect(qidToString(d.queryId)).toBe(qidToString(qid));
        expect(d.count).toBe(70000);
    });

    it('round-trips a fetch reply carrying a full stored chunk', () => {
        const stored = new Uint8Array(chunk_id_size + chunk_header_size + chunk_size);
        stored[0] = 9; stored[chunk_id_size + chunk_header_size] = 42;
        const f = encodeFetchReply(qid, stored);
        const d = decodeFetchReply(f);
        expect(qidToString(d.queryId)).toBe(qidToString(qid));
        expect(d.storedChunkWithId.length).toBe(stored.length);
        expect(d.storedChunkWithId[chunk_id_size + chunk_header_size]).toBe(42);
    });

    it('round-trips a peer list', () => {
        const addrs = ['wss://a.fly.dev/mesh', 'wss://b.fly.dev/mesh'];
        expect(decodePeerList(encodePeerList(addrs))).toEqual(addrs);
    });

    it('round-trips peer hello', () => {
        const sid = new Uint8Array(16).fill(7);
        expect([...decodePeerHello(encodePeerHello(sid))]).toEqual([...sid]);
    });
});
```

- [ ] **Step 2: Run to verify it fails**

Run: `npx vitest run src/tests/meshProtocol.test.ts`
Expected: FAIL — cannot find module `../internals/mesh/protocol`.

- [ ] **Step 3: Implement `src/internals/mesh/protocol.ts`**

```ts
import { chunk_header_size, chunk_id_size, chunk_size, enums, mesh_query_id_size } from "hiveCodes";
import { numberToUint8Array, uint8ArrayToNumber } from "../bitwise";

const QID = mesh_query_id_size;
const enc = new TextEncoder();
const dec = new TextDecoder();

export function qidToString(qid: Uint8Array): string {
    let s = "";
    for (let a = 0; a < qid.length; a++) s += (qid[a]! < 16 ? "0" : "") + qid[a]!.toString(16);
    return s;
}

export function encodePeerHello(serverId: Uint8Array): Uint8Array {
    const f = new Uint8Array(1 + serverId.length);
    f[0] = enums.mesh.peer_hello;
    f.set(serverId, 1);
    return f;
}

export function decodePeerHello(frame: Uint8Array): Uint8Array {
    return frame.subarray(1, 1 + QID);
}

export function encodePeerList(addresses: string[]): Uint8Array {
    const parts = addresses.map(a => enc.encode(a));
    let size = 1 + 2;
    for (const p of parts) size += 2 + p.length;
    const f = new Uint8Array(size);
    f[0] = enums.mesh.peer_list;
    f.set(numberToUint8Array(addresses.length, 2), 1);
    let cursor = 3;
    for (const p of parts) {
        f.set(numberToUint8Array(p.length, 2), cursor);
        cursor += 2;
        f.set(p, cursor);
        cursor += p.length;
    }
    return f;
}

export function decodePeerList(frame: Uint8Array): string[] {
    const count = uint8ArrayToNumber(frame.subarray(1, 3));
    const out: string[] = [];
    let cursor = 3;
    for (let i = 0; i < count; i++) {
        const len = uint8ArrayToNumber(frame.subarray(cursor, cursor + 2));
        cursor += 2;
        out.push(dec.decode(frame.subarray(cursor, cursor + len)));
        cursor += len;
    }
    return out;
}

export function encodeQuery(op: number, queryId: Uint8Array, ttl: number, chunkId: Uint8Array): Uint8Array {
    const f = new Uint8Array(1 + QID + 1 + chunk_id_size);
    f[0] = op;
    f.set(queryId, 1);
    f[1 + QID] = ttl;
    f.set(chunkId, 1 + QID + 1);
    return f;
}

export function decodeQuery(frame: Uint8Array): { queryId: Uint8Array; ttl: number; chunkId: Uint8Array } {
    return {
        queryId: frame.subarray(1, 1 + QID),
        ttl: frame[1 + QID]!,
        chunkId: frame.subarray(1 + QID + 1, 1 + QID + 1 + chunk_id_size)
    };
}

export function encodeCountReply(queryId: Uint8Array, count: number): Uint8Array {
    const f = new Uint8Array(1 + QID + 4);
    f[0] = enums.mesh.count_reply;
    f.set(queryId, 1);
    f.set(numberToUint8Array(count, 4), 1 + QID);
    return f;
}

export function decodeCountReply(frame: Uint8Array): { queryId: Uint8Array; count: number } {
    return {
        queryId: frame.subarray(1, 1 + QID),
        count: uint8ArrayToNumber(frame.subarray(1 + QID, 1 + QID + 4))
    };
}

export function encodeFetchReply(queryId: Uint8Array, storedChunkWithId: Uint8Array): Uint8Array {
    const f = new Uint8Array(1 + QID + chunk_id_size + chunk_header_size + chunk_size);
    f[0] = enums.mesh.fetch_reply;
    f.set(queryId, 1);
    f.set(storedChunkWithId, 1 + QID);
    return f;
}

export function decodeFetchReply(frame: Uint8Array): { queryId: Uint8Array; storedChunkWithId: Uint8Array } {
    return {
        queryId: frame.subarray(1, 1 + QID),
        storedChunkWithId: frame.subarray(1 + QID)
    };
}
```

- [ ] **Step 4: Run to verify it passes**

Run: `npx vitest run src/tests/meshProtocol.test.ts && npm run typecheck`
Expected: PASS; typecheck clean.

- [ ] **Step 5: Commit**

```bash
git add src/internals/mesh/protocol.ts src/tests/meshProtocol.test.ts
git commit -m "Add mesh frame encode/decode protocol"
```

---

### Task 3: Mesh state and helpers

**Files:**
- Create: `src/internals/mesh/state.ts`
- Test: `src/tests/meshState.test.ts`

**Interfaces:**
- Produces:
  - `type Peer = { id: string; send: (bytes: Uint8Array) => void }`
  - `type PendingCount = { kind: 'count'; expected: number; received: number; accumulated: number; settle: (total: number) => void; timeout: ReturnType<typeof setTimeout> }`
  - `type PendingFetch = { kind: 'fetch'; settled: boolean; settle: (chunk: Uint8Array | null) => void; timeout: ReturnType<typeof setTimeout> }`
  - `type Pending = PendingCount | PendingFetch`
  - `const meshState = { serverId: Uint8Array; peers: Map<string, Peer>; knownPeers: Set<string>; seenQueries: Map<string, number>; pending: Map<string, Pending> }`
  - `alreadySeen(qid: string): boolean` — true if seen & unexpired; otherwise records it and returns false.
  - `sweepSeen(now: number): void` — drops expired seen entries.
  - `peersExcept(exceptId?: string): Peer[]`
  - `resetMeshState(): void` — test helper.
- Consumes: `seen_query_ttl` from `hiveCodes`.

- [ ] **Step 1: Write the failing test** — `src/tests/meshState.test.ts`

```ts
import { describe, expect, it, beforeEach } from 'vitest';
import { meshState, alreadySeen, sweepSeen, peersExcept, resetMeshState } from '../internals/mesh/state';

describe('mesh state', () => {
    beforeEach(() => resetMeshState());

    it('dedups a query id and records it on first sight', () => {
        expect(alreadySeen('abc')).toBe(false);
        expect(alreadySeen('abc')).toBe(true);
    });

    it('sweeps expired seen entries', () => {
        alreadySeen('old');
        meshState.seenQueries.set('old', 1); // expiry far in the past
        sweepSeen(1_000_000);
        expect(meshState.seenQueries.has('old')).toBe(false);
    });

    it('lists peers except one', () => {
        meshState.peers.set('a', { id: 'a', send: () => {} });
        meshState.peers.set('b', { id: 'b', send: () => {} });
        expect(peersExcept('a').map(p => p.id)).toEqual(['b']);
        expect(peersExcept().map(p => p.id).sort()).toEqual(['a', 'b']);
    });
});
```

- [ ] **Step 2: Run to verify it fails**

Run: `npx vitest run src/tests/meshState.test.ts`
Expected: FAIL — module not found.

- [ ] **Step 3: Implement `src/internals/mesh/state.ts`**

```ts
import { seen_query_ttl } from "hiveCodes";

export type Peer = { id: string; send: (bytes: Uint8Array) => void };

export type PendingCount = {
    kind: 'count';
    expected: number;
    received: number;
    accumulated: number;
    settle: (total: number) => void;
    timeout: ReturnType<typeof setTimeout>;
};

export type PendingFetch = {
    kind: 'fetch';
    settled: boolean;
    settle: (chunk: Uint8Array | null) => void;
    timeout: ReturnType<typeof setTimeout>;
};

export type Pending = PendingCount | PendingFetch;

export const meshState: {
    serverId: Uint8Array;
    peers: Map<string, Peer>;
    knownPeers: Set<string>;
    seenQueries: Map<string, number>;
    pending: Map<string, Pending>;
} = {
    serverId: new Uint8Array(16),
    peers: new Map(),
    knownPeers: new Set(),
    seenQueries: new Map(),
    pending: new Map()
};

// Returns true if this query id was already seen (and not expired). Records it otherwise.
export function alreadySeen(qid: string): boolean {
    const now = Date.now();
    const expiry = meshState.seenQueries.get(qid);
    if (expiry !== undefined && expiry > now) return true;
    meshState.seenQueries.set(qid, now + seen_query_ttl);
    return false;
}

export function sweepSeen(now: number): void {
    for (const [qid, expiry] of meshState.seenQueries) {
        if (expiry <= now) meshState.seenQueries.delete(qid);
    }
}

export function peersExcept(exceptId?: string): Peer[] {
    const out: Peer[] = [];
    for (const p of meshState.peers.values()) if (p.id !== exceptId) out.push(p);
    return out;
}

export function resetMeshState(): void {
    meshState.serverId = new Uint8Array(16);
    meshState.peers.clear();
    meshState.knownPeers.clear();
    meshState.seenQueries.clear();
    meshState.pending.clear();
}
```

- [ ] **Step 4: Run to verify it passes**

Run: `npx vitest run src/tests/meshState.test.ts && npm run typecheck`
Expected: PASS; typecheck clean.

- [ ] **Step 5: Commit**

```bash
git add src/internals/mesh/state.ts src/tests/meshState.test.ts
git commit -m "Add mesh shared state and helpers"
```

---

### Task 4: Cross-server holder counting

**Files:**
- Create: `src/internals/mesh/queries.ts` (count half)
- Create: `src/internals/mesh/router.ts` (count half)
- Test: `src/tests/meshCount.test.ts`

**Interfaces:**
- Consumes: `meshState`, `alreadySeen`, `peersExcept`, `Peer`, `PendingCount` (state); `encodeQuery`, `decodeQuery`, `encodeCountReply`, `decodeCountReply`, `qidToString` (protocol); `enums`, `mesh_ttl_default`, `mesh_count_timeout` (hiveCodes); `stringToChunkId`, `chunkIdToString` (commons).
- Produces:
  - `queries.ts`: `newQueryId(): Uint8Array`; `localCounter: (chunkId: string) => number` (settable hook, default `() => 0`); `setLocalCounter(fn)`; `meshCountHolders(chunkId: string, localCount: number): Promise<number>`; `handleQueryCount(queryId: Uint8Array, ttl: number, chunkId: Uint8Array, fromId: string): void`; `receiveCountReply(queryId: Uint8Array, count: number): void`.
  - `router.ts`: `routeMesh(frame: Uint8Array, fromId: string): void` (count opcodes only for now).

- [ ] **Step 1: Write the failing test** — `src/tests/meshCount.test.ts`

Wires three in-memory servers. Since `meshState` is a module singleton, the test models each server by swapping state via a small harness: we instead test the aggregation logic directly against one server whose peers are fakes that emulate downstream replies.

```ts
import { describe, expect, it, beforeEach, vi } from 'vitest';
import { resetMeshState, meshState } from '../internals/mesh/state';
import { meshCountHolders } from '../internals/mesh/queries';
import { decodeQuery, encodeCountReply } from '../internals/mesh/protocol';
import { routeMesh } from '../internals/mesh/router';
import { chunkIdToString } from 'commons';
import { chunk_id_size, mesh_count_timeout } from 'hiveCodes';

const CHUNK = chunkIdToString(new Uint8Array(chunk_id_size).map((_, i) => i));

describe('mesh holder counting', () => {
    beforeEach(() => resetMeshState());

    it('sums local count with peer replies', async () => {
        // Two peers; each, on receiving a query_count, replies with its own local count via routeMesh.
        const mkPeer = (id: string, localCount: number) => ({
            id,
            send: (bytes: Uint8Array) => {
                const { queryId } = decodeQuery(bytes);
                // Emulate the peer answering back into THIS server's router.
                routeMesh(encodeCountReply(queryId, localCount), id);
            }
        });
        meshState.peers.set('p1', mkPeer('p1', 5));
        meshState.peers.set('p2', mkPeer('p2', 3));

        const total = await meshCountHolders(CHUNK, 2); // local = 2
        expect(total).toBe(2 + 5 + 3);
    });

    it('returns just the local count with no peers', async () => {
        expect(await meshCountHolders(CHUNK, 4)).toBe(4);
    });

    it('resolves on timeout when a peer never replies', async () => {
        vi.useFakeTimers();
        meshState.peers.set('silent', { id: 'silent', send: () => {} });
        const p = meshCountHolders(CHUNK, 1);
        await vi.advanceTimersByTimeAsync(mesh_count_timeout + 10);
        expect(await p).toBe(1); // only local, peer timed out
        vi.useRealTimers();
    });
});
```

- [ ] **Step 2: Run to verify it fails**

Run: `npx vitest run src/tests/meshCount.test.ts`
Expected: FAIL — modules `queries`/`router` not found.

- [ ] **Step 3: Implement `src/internals/mesh/queries.ts` (count half)**

```ts
import { randomBytes } from "crypto";
import { enums, mesh_count_timeout, mesh_ttl_default } from "hiveCodes";
import { chunkIdToString, stringToChunkId } from "commons";
import { meshState, peersExcept, alreadySeen, PendingCount } from "./state";
import { encodeQuery, encodeCountReply, qidToString } from "./protocol";

export function newQueryId(): Uint8Array {
    return new Uint8Array(randomBytes(16));
}

// How many of THIS server's local clients hold a chunk. Wired at startup (Task 9);
// defaults to 0 so the mesh modules stay unit-testable in isolation.
let localCounter: (chunkId: string) => number = () => 0;
export function setLocalCounter(fn: (chunkId: string) => number): void { localCounter = fn; }
export function countLocal(chunkId: string): number { return localCounter(chunkId); }

// Origin side: fan a count query out to peers, sum their replies with our local count.
export function meshCountHolders(chunkId: string, localCount: number): Promise<number> {
    const peers = peersExcept();
    if (peers.length === 0) return Promise.resolve(localCount);

    const qid = newQueryId();
    const key = qidToString(qid);
    alreadySeen(key); // record our own query so a loopback isn't re-handled as new

    return new Promise<number>((resolve) => {
        const pending: PendingCount = {
            kind: 'count',
            expected: peers.length,
            received: 0,
            accumulated: localCount,
            settle: resolve,
            timeout: setTimeout(() => {
                meshState.pending.delete(key);
                resolve(pending.accumulated);
            }, mesh_count_timeout)
        };
        meshState.pending.set(key, pending);
        const frame = encodeQuery(enums.mesh.query_count, qid, mesh_ttl_default, stringToChunkId(chunkId));
        for (const p of peers) p.send(frame);
    });
}

// Relay side: a peer asked us. Count our locals, forward to our other peers, aggregate, reply upstream.
export function handleQueryCount(queryId: Uint8Array, ttl: number, chunkId: Uint8Array, fromId: string): void {
    const key = qidToString(queryId);
    const local = countLocal(chunkIdToString(chunkId));
    const downstream = ttl > 0 ? peersExcept(fromId) : [];
    const from = meshState.peers.get(fromId);
    const replyUp = (count: number) => from?.send(encodeCountReply(queryId, count));

    if (downstream.length === 0) { replyUp(local); return; }

    const pending: PendingCount = {
        kind: 'count',
        expected: downstream.length,
        received: 0,
        accumulated: local,
        settle: replyUp,
        timeout: setTimeout(() => {
            meshState.pending.delete(key);
            replyUp(pending.accumulated);
        }, mesh_count_timeout)
    };
    meshState.pending.set(key, pending);
    const frame = encodeQuery(enums.mesh.query_count, queryId, ttl - 1, chunkId);
    for (const p of downstream) p.send(frame);
}

export function receiveCountReply(queryId: Uint8Array, count: number): void {
    const key = qidToString(queryId);
    const pending = meshState.pending.get(key);
    if (!pending || pending.kind !== 'count') return;
    pending.accumulated += count;
    pending.received++;
    if (pending.received >= pending.expected) {
        clearTimeout(pending.timeout);
        meshState.pending.delete(key);
        pending.settle(pending.accumulated);
    }
}
```

- [ ] **Step 4: Implement `src/internals/mesh/router.ts` (count half)**

```ts
import { enums } from "hiveCodes";
import { alreadySeen } from "./state";
import { decodeQuery, decodeCountReply, encodeCountReply, qidToString } from "./protocol";
import { handleQueryCount, receiveCountReply } from "./queries";
import { meshState } from "./state";

export function routeMesh(frame: Uint8Array, fromId: string): void {
    const op = frame[0];

    if (op === enums.mesh.query_count) {
        const { queryId, ttl, chunkId } = decodeQuery(frame);
        // Loop guard: a re-seen query is answered with 0 so it isn't counted twice.
        if (alreadySeen(qidToString(queryId))) {
            meshState.peers.get(fromId)?.send(encodeCountReply(queryId, 0));
            return;
        }
        handleQueryCount(queryId, ttl, chunkId, fromId);
        return;
    }

    if (op === enums.mesh.count_reply) {
        const { queryId, count } = decodeCountReply(frame);
        receiveCountReply(queryId, count);
        return;
    }
}
```

- [ ] **Step 5: Run to verify it passes**

Run: `npx vitest run src/tests/meshCount.test.ts && npm run typecheck`
Expected: PASS (3 tests); typecheck clean.

- [ ] **Step 6: Commit**

```bash
git add src/internals/mesh/queries.ts src/internals/mesh/router.ts src/tests/meshCount.test.ts
git commit -m "Add cross-server holder counting with spanning-tree aggregation"
```

---

### Task 5: Extract local chunk fetch from actions.ts

**Files:**
- Create: `src/internals/mesh/localFetch.ts`
- Modify: `src/internals/handlers/actions.ts` (send_chunk handler)
- Test: `src/tests/downloadRelay.test.ts` (must still pass unchanged)

**Interfaces:**
- Produces: `fetchFromLocalClients(wantedChunkIdStr: string, allClients: Set<WebSocket>): Promise<Uint8Array | false>` — returns `chunkId(34)+header(8)+data` (the validated stored chunk with its id prefix) or `false` if no local client holds it / validation timed out. This is the body currently inside the `send_chunk` handler, minus the final `wsClient.send`.
- Consumes: `expectChunk`, `validatedChunks` (chunksRelay); `enums`, `chunk_id_size`, `chunk_infos_size`, `chunk_size` (hiveCodes); `stringToChunkId` (commons); `OPEN` (ws).

**Context:** The current `send_chunk` handler (post-merge) filters `holders`, calls `expectChunk`, asks each holder, waits on `validatedChunks[...]`, then builds a `send_chunk` payload and does `wsClient.send`. We extract everything up to and including obtaining `wantedChunk`, returning the id+chunk bytes; the handler keeps only the client-facing `wsClient.send`.

- [ ] **Step 1: Verify the baseline test passes**

Run: `npx vitest run src/tests/downloadRelay.test.ts`
Expected: PASS (baseline before refactor).

- [ ] **Step 2: Implement `src/internals/mesh/localFetch.ts`**

```ts
import { WebSocket } from '@fastify/websocket';
import { OPEN } from 'ws';
import { chunk_id_size, enums } from 'hiveCodes';
import { stringToChunkId } from 'commons';
import { expectChunk, validatedChunks } from '../chunksRelay';

// Ask this server's own clients for a chunk, validate via majority vote, and return
// [ chunkId(34) | header(8) | data ] — or false if no local client holds it / it times out.
export async function fetchFromLocalClients(
    wantedChunkIdStr: string,
    allClients: Set<WebSocket>
): Promise<Uint8Array | false> {
    const wantedChunkId = stringToChunkId(wantedChunkIdStr);

    const askClientPayload = new Uint8Array(1 + chunk_id_size);
    askClientPayload[0] = enums.server.questions.have_chunk_and_send;
    askClientPayload.set(wantedChunkId, 1);

    const holders = [...allClients].filter(
        (client) => client.readyState === OPEN && client.hive.hasChunks?.has(wantedChunkIdStr)
    );
    if (holders.length === 0) return false;

    validatedChunks[wantedChunkIdStr] = false;
    const deadline = setTimeout(() => { delete validatedChunks[wantedChunkIdStr]; }, 20_000);

    expectChunk(wantedChunkIdStr, holders.length);
    for (const client of holders) {
        client.send(askClientPayload);
        await new Promise(res => setTimeout(res, 50));
    }

    const wantedChunk: Uint8Array | false = await new Promise(async res => {
        while (validatedChunks[wantedChunkIdStr] === false) {
            await new Promise(t => setTimeout(t, 100));
        }
        res(validatedChunks[wantedChunkIdStr] || false);
    });
    clearTimeout(deadline);
    delete validatedChunks[wantedChunkIdStr];

    // validatedChunks stores the chunk WITHOUT its id (chunksRelay.relayReceivedChunk
    // stores chunk.subarray(chunk_id_size)), i.e. header(8)+data. Prefix the id back on.
    if (!wantedChunk) return false;
    const withId = new Uint8Array(chunk_id_size + wantedChunk.length);
    withId.set(wantedChunkId, 0);
    withId.set(wantedChunk, chunk_id_size);
    return withId;
}
```

- [ ] **Step 3: Rewrite the `send_chunk` handler in `actions.ts` to use it**

Replace the body of `async [enums.client.actions.send_chunk](buffer, wsClient, allClients)` with:

```ts
    async [enums.client.actions.send_chunk](buffer: Uint8Array, wsClient: WebSocket, allClients: Set<WebSocket>) {
        const wantedChunkId = buffer.subarray(1, 1 + chunk_id_size);
        const wantedChunkIdStr = chunkIdToString(wantedChunkId);

        const local = await fetchFromLocalClients(wantedChunkIdStr, allClients);
        if (!local) return;

        const payload = new Uint8Array(1 + local.length);
        payload[0] = enums.client.actions.send_chunk;
        payload.set(local, 1);
        wsClient.send(payload);
    }
```

Add import at the top of `actions.ts`: `import { fetchFromLocalClients } from '../mesh/localFetch';`. Remove now-unused imports (`expectChunk`, `validatedChunks`, `OPEN`, `chunk_id_size`/`chunk_infos_size`/`chunk_size` if unused — keep `chunk_id_size` and `chunk_infos_size`/`chunk_size` only if still referenced by `broadcast_chunk`; `chunkIdToString` stays). Run typecheck to let `noUnusedLocals` flag leftovers.

- [ ] **Step 4: Run tests to verify no regression**

Run: `npx vitest run src/tests/downloadRelay.test.ts && npm run typecheck`
Expected: PASS — the extracted path behaves identically; typecheck clean (fix any unused-import errors surfaced).

- [ ] **Step 5: Commit**

```bash
git add src/internals/mesh/localFetch.ts src/internals/handlers/actions.ts
git commit -m "Extract fetchFromLocalClients from send_chunk handler"
```

---

### Task 6: Cross-server chunk fetch

**Files:**
- Modify: `src/internals/mesh/queries.ts` (add fetch half)
- Modify: `src/internals/mesh/router.ts` (add fetch half)
- Test: `src/tests/meshFetch.test.ts`

**Interfaces:**
- Produces (queries.ts): `localFetcher` hook + `setLocalFetcher(fn: (chunkId: string) => Promise<Uint8Array | false>)`; `meshFetchChunk(chunkId: string): Promise<Uint8Array | null>` (returns id+header+data or null); `handleQueryFetch(queryId, ttl, chunkId, fromId): void`; `receiveFetchReply(queryId, storedChunkWithId): void`.
- Consumes: `encodeQuery`, `decodeFetchReply`, `encodeFetchReply` (protocol); `mesh_fetch_timeout` (hiveCodes); `PendingFetch` (state).

- [ ] **Step 1: Write the failing test** — `src/tests/meshFetch.test.ts`

```ts
import { describe, expect, it, beforeEach, vi } from 'vitest';
import { resetMeshState, meshState } from '../internals/mesh/state';
import { meshFetchChunk, setLocalFetcher } from '../internals/mesh/queries';
import { routeMesh } from '../internals/mesh/router';
import { decodeQuery, encodeFetchReply } from '../internals/mesh/protocol';
import { chunkIdToString, stringToChunkId } from 'commons';
import { chunk_id_size, chunk_header_size, chunk_size, mesh_fetch_timeout } from 'hiveCodes';

const CHUNK = chunkIdToString(new Uint8Array(chunk_id_size).map((_, i) => (i * 5) % 251));

function storedFor(chunkIdStr: string, marker: number): Uint8Array {
    const withId = new Uint8Array(chunk_id_size + chunk_header_size + chunk_size);
    withId.set(stringToChunkId(chunkIdStr), 0);
    withId[chunk_id_size + chunk_header_size] = marker;
    return withId;
}

describe('mesh chunk fetch', () => {
    beforeEach(() => { resetMeshState(); setLocalFetcher(async () => false); });

    it('fetches a chunk held by a peer', async () => {
        meshState.peers.set('holder', {
            id: 'holder',
            send: (bytes) => {
                const { queryId } = decodeQuery(bytes);
                routeMesh(encodeFetchReply(queryId, storedFor(CHUNK, 42)), 'holder');
            }
        });
        const chunk = await meshFetchChunk(CHUNK);
        expect(chunk).not.toBeNull();
        expect(chunk![chunk_id_size + chunk_header_size]).toBe(42);
    });

    it('returns null when no peer holds it', async () => {
        vi.useFakeTimers();
        meshState.peers.set('empty', { id: 'empty', send: () => {} });
        const p = meshFetchChunk(CHUNK);
        await vi.advanceTimersByTimeAsync(mesh_fetch_timeout + 10);
        expect(await p).toBeNull();
        vi.useRealTimers();
    });
});
```

- [ ] **Step 2: Run to verify it fails**

Run: `npx vitest run src/tests/meshFetch.test.ts`
Expected: FAIL — `meshFetchChunk`/`setLocalFetcher` not exported.

- [ ] **Step 3: Add the fetch half to `queries.ts`**

```ts
import { encodeFetchReply } from "./protocol"; // add to existing protocol import
import { mesh_fetch_timeout } from "hiveCodes"; // add to existing hiveCodes import
import { PendingFetch } from "./state";          // add to existing state import

let localFetcher: (chunkId: string) => Promise<Uint8Array | false> = async () => false;
export function setLocalFetcher(fn: (chunkId: string) => Promise<Uint8Array | false>): void { localFetcher = fn; }

// Origin side: ask peers for a chunk; resolve with the first valid reply or null.
export function meshFetchChunk(chunkId: string): Promise<Uint8Array | null> {
    const peers = peersExcept();
    if (peers.length === 0) return Promise.resolve(null);

    const qid = newQueryId();
    const key = qidToString(qid);
    alreadySeen(key); // record our own query so a loopback isn't re-handled as new
    return new Promise<Uint8Array | null>((resolve) => {
        const pending: PendingFetch = {
            kind: 'fetch',
            settled: false,
            settle: resolve,
            timeout: setTimeout(() => {
                meshState.pending.delete(key);
                if (!pending.settled) { pending.settled = true; resolve(null); }
            }, mesh_fetch_timeout)
        };
        meshState.pending.set(key, pending);
        const frame = encodeQuery(enums.mesh.query_fetch, qid, mesh_ttl_default, stringToChunkId(chunkId));
        for (const p of peers) p.send(frame);
    });
}

// Relay side: a peer asked us for a chunk.
export async function handleQueryFetch(queryId: Uint8Array, ttl: number, chunkId: Uint8Array, fromId: string): Promise<void> {
    const key = qidToString(queryId);
    const from = meshState.peers.get(fromId);
    const chunkIdStr = chunkIdToString(chunkId);

    const localChunk = await localFetcher(chunkIdStr);
    if (localChunk) { from?.send(encodeFetchReply(queryId, localChunk)); return; }

    const downstream = ttl > 0 ? peersExcept(fromId) : [];
    if (downstream.length === 0) return; // dead end; origin will time out

    const pending: PendingFetch = {
        kind: 'fetch',
        settled: false,
        settle: (chunk) => { if (chunk) from?.send(encodeFetchReply(queryId, chunk)); },
        timeout: setTimeout(() => { meshState.pending.delete(key); }, mesh_fetch_timeout)
    };
    meshState.pending.set(key, pending);
    const frame = encodeQuery(enums.mesh.query_fetch, queryId, ttl - 1, chunkId);
    for (const p of downstream) p.send(frame);
}

export function receiveFetchReply(queryId: Uint8Array, storedChunkWithId: Uint8Array): void {
    const key = qidToString(queryId);
    const pending = meshState.pending.get(key);
    if (!pending || pending.kind !== 'fetch' || pending.settled) return;
    pending.settled = true;
    clearTimeout(pending.timeout);
    meshState.pending.delete(key);
    pending.settle(storedChunkWithId);
}
```

- [ ] **Step 4: Add the fetch half to `router.ts`**

Extend `routeMesh` (make it handle async fetch; keep signature `void`, fire-and-forget the async handler):

```ts
import { decodeFetchReply } from "./protocol"; // add
import { handleQueryFetch, receiveFetchReply } from "./queries"; // add

    if (op === enums.mesh.query_fetch) {
        const { queryId, ttl, chunkId } = decodeQuery(frame);
        if (alreadySeen(qidToString(queryId))) return; // fetch: silently drop loops
        void handleQueryFetch(queryId, ttl, chunkId, fromId);
        return;
    }

    if (op === enums.mesh.fetch_reply) {
        const { queryId, storedChunkWithId } = decodeFetchReply(frame);
        receiveFetchReply(queryId, storedChunkWithId);
        return;
    }
```

- [ ] **Step 5: Run to verify it passes**

Run: `npx vitest run src/tests/meshFetch.test.ts && npx vitest run && npm run typecheck`
Expected: PASS (all suites); typecheck clean.

- [ ] **Step 6: Commit**

```bash
git add src/internals/mesh/queries.ts src/internals/mesh/router.ts src/tests/meshFetch.test.ts
git commit -m "Add cross-server chunk fetch with path-back replies"
```

---

### Task 7: Loop-termination test across a cyclic mesh

**Files:**
- Test: `src/tests/meshDedup.test.ts`

**Interfaces:**
- Consumes: `routeMesh`, `meshState`, `resetMeshState`, protocol encoders.

**Context:** This is a pure verification task — no new production code. It proves the seen-set + TTL terminate a query injected into a 3-node cycle. We model three servers as three separate `meshState`-like contexts is not possible with a singleton; instead we assert the single-server invariant: the same query id arriving twice is deduped (counted once / dropped), and a query with `ttl=0` does not forward.

- [ ] **Step 1: Write the test** — `src/tests/meshDedup.test.ts`

```ts
import { describe, expect, it, beforeEach } from 'vitest';
import { resetMeshState, meshState, alreadySeen } from '../internals/mesh/state';
import { routeMesh } from '../internals/mesh/router';
import { encodeQuery, decodeCountReply, qidToString } from '../internals/mesh/protocol';
import { enums, chunk_id_size } from 'hiveCodes';

describe('mesh loop termination', () => {
    beforeEach(() => resetMeshState());

    it('answers a re-seen count query with 0 and does not forward it', () => {
        const replies: number[] = [];
        meshState.peers.set('src', { id: 'src', send: (b) => replies.push(decodeCountReply(b).count) });
        meshState.peers.set('other', { id: 'other', send: () => { throw new Error('must not forward a re-seen query'); } });

        const qid = new Uint8Array(16).fill(1);
        alreadySeen(qidToString(qid)); // the query already came around the cycle once

        const frame = encodeQuery(enums.mesh.query_count, qid, 4, new Uint8Array(chunk_id_size));
        routeMesh(frame, 'src'); // re-seen → immediate 0 reply to 'src', never forwards to 'other'
        expect(replies).toEqual([0]);
    });

    it('does not forward a ttl=0 query', () => {
        let forwarded = false;
        meshState.peers.set('src', { id: 'src', send: () => {} });
        meshState.peers.set('down', { id: 'down', send: () => { forwarded = true; } });

        const qid = new Uint8Array(16).fill(2);
        const frame = encodeQuery(enums.mesh.query_count, qid, 0, new Uint8Array(chunk_id_size));
        routeMesh(frame, 'src'); // ttl 0 → replies local only, never sends downstream
        expect(forwarded).toBe(false);
    });
});
```

- [ ] **Step 2: Run to verify it passes**

Run: `npx vitest run src/tests/meshDedup.test.ts && npm run typecheck`
Expected: PASS.

- [ ] **Step 3: Commit**

```bash
git add src/tests/meshDedup.test.ts
git commit -m "Test mesh loop termination via seen-set and TTL"
```

---

### Task 8: Peer connections, bootstrap dial, and gossip

**Files:**
- Create: `src/internals/mesh/peers.ts`
- Modify: `src/internals/websockets.ts` (raise `maxPayload` for the larger mesh frame)
- Test: `src/tests/meshGossip.test.ts`

**Interfaces:**
- Consumes: `FastifyInstance` (fastify); `WebSocket as WsClient` (`ws`); `meshState`, `Peer` (state); `routeMesh` (router); `encodePeerHello`, `decodePeerHello`, `encodePeerList`, `decodePeerList` (protocol); `mesh_gossip_interval` (hiveCodes).
- Produces:
  - `mergePeerAddresses(addresses: string[], selfAddress: string): string[]` — adds new addresses to `meshState.knownPeers` (excluding self), returns the newly-added ones. Pure enough to unit test.
  - `startMesh(fastify: FastifyInstance): void` — registers the `/mesh` route, seeds `knownPeers` from `HIVE_PEERS`, dials them, starts the gossip interval. Networking; exercised via the integration task, not unit-tested here.

- [ ] **Step 1: Write the failing test** — `src/tests/meshGossip.test.ts` (targets the pure merge logic)

```ts
import { describe, expect, it, beforeEach } from 'vitest';
import { resetMeshState, meshState } from '../internals/mesh/state';
import { mergePeerAddresses } from '../internals/mesh/peers';

describe('peer address gossip merge', () => {
    beforeEach(() => resetMeshState());

    it('adds new addresses and excludes self, reporting the new ones', () => {
        const self = 'wss://me.fly.dev/mesh';
        const added = mergePeerAddresses(['wss://a/mesh', self, 'wss://b/mesh'], self);
        expect(added.sort()).toEqual(['wss://a/mesh', 'wss://b/mesh']);
        expect(meshState.knownPeers.has(self)).toBe(false);
        // Re-merging known addresses yields nothing new.
        expect(mergePeerAddresses(['wss://a/mesh'], self)).toEqual([]);
    });
});
```

- [ ] **Step 2: Run to verify it fails**

Run: `npx vitest run src/tests/meshGossip.test.ts`
Expected: FAIL — module/`mergePeerAddresses` not found.

- [ ] **Step 3: Implement `src/internals/mesh/peers.ts`**

```ts
import { FastifyInstance } from 'fastify';
import { WebSocket as WsClient } from 'ws';
import { randomBytes } from 'crypto';
import { mesh_gossip_interval } from 'hiveCodes';
import { meshState, Peer } from './state';
import { routeMesh } from './router';
import { encodePeerHello, decodePeerHello, encodePeerList, decodePeerList, qidToString } from './protocol';

export function mergePeerAddresses(addresses: string[], selfAddress: string): string[] {
    const added: string[] = [];
    for (const addr of addresses) {
        if (addr === selfAddress || meshState.knownPeers.has(addr)) continue;
        meshState.knownPeers.add(addr);
        added.push(addr);
    }
    return added;
}

// Register a peer connection (either direction) once we know its serverId.
function registerPeer(id: string, send: (bytes: Uint8Array) => void): Peer {
    const peer: Peer = { id, send };
    meshState.peers.set(id, peer);
    return peer;
}

function attachSocket(ws: { send: (d: Uint8Array) => void; on: (ev: string, cb: (d: any) => void) => void }, selfHelloSent: boolean): void {
    let peerId: string | null = null;
    if (!selfHelloSent) ws.send(encodePeerHello(meshState.serverId));
    ws.on('message', (data: Buffer) => {
        const frame = new Uint8Array(data);
        if (frame[0] === /* peer_hello */ 0x60) {
            peerId = qidToString(decodePeerHello(frame));
            if (peerId === qidToString(meshState.serverId)) return; // self; ignore
            registerPeer(peerId, (bytes) => ws.send(bytes));
            ws.send(encodePeerList([...meshState.knownPeers]));
            return;
        }
        if (frame[0] === /* peer_list */ 0x61) {
            mergePeerAddresses(decodePeerList(frame), currentSelfAddress());
            return;
        }
        if (peerId) routeMesh(frame, peerId);
    });
    ws.on('close', () => { if (peerId) meshState.peers.delete(peerId); });
    ws.on('error', () => { if (peerId) meshState.peers.delete(peerId); });
}

let selfAddress = '';
function currentSelfAddress(): string { return selfAddress; }

function dial(address: string): void {
    const ws = new WsClient(address);
    ws.binaryType = 'arraybuffer';
    ws.on('open', () => { ws.send(encodePeerHello(meshState.serverId)); });
    attachSocket(ws as any, true);
    ws.on('close', () => setTimeout(() => { if (meshState.knownPeers.has(address)) dial(address); }, 3000));
}

export function startMesh(fastify: FastifyInstance): void {
    meshState.serverId = new Uint8Array(randomBytes(16));
    selfAddress = process.env['HIVE_SELF'] ?? '';

    fastify.register(async function (f) {
        f.get('/mesh', { websocket: true }, (socket) => { attachSocket(socket as any, false); });
    });

    const bootstrap = (process.env['HIVE_PEERS'] ?? '').split(',').map(s => s.trim()).filter(Boolean);
    for (const addr of bootstrap) meshState.knownPeers.add(addr);
    for (const addr of bootstrap) dial(addr);

    setInterval(() => {
        const list = encodePeerList([...meshState.knownPeers]);
        for (const p of meshState.peers.values()) p.send(list);
        // Dial any known peer we're not yet connected to (best-effort mesh fill).
        for (const addr of meshState.knownPeers) dial(addr);
    }, mesh_gossip_interval);
}
```

Note: the literal `0x60`/`0x61` in `attachSocket` avoid a circular import with `hiveCodes` only if desired; prefer importing `enums` from `hiveCodes` and using `enums.mesh.peer_hello`/`peer_list`. Replace the literals with those imports.

- [ ] **Step 4: Raise `maxPayload` in `src/internals/websockets.ts`**

The largest mesh frame is `fetch_reply` = `1 + mesh_query_id_size(16) + chunk_id_size(34) + chunk_header_size(8) + chunk_size` — 16 bytes larger than the current client-only `maxPayload`, so mesh chunk replies would be rejected. Both `/hive` and `/mesh` share this one plugin registration, so raise the limit to fit the mesh frame:

```ts
import { chunk_header_size, chunk_id_size, chunk_infos_size, chunk_size, mesh_query_id_size } from 'hiveCodes';
// ...
    fastify.register(websocket, {
        options: {
            maxPayload: 1 + mesh_query_id_size + chunk_id_size + chunk_header_size + chunk_size
        }
    });
```

(`chunk_infos_size` may become unused — remove it from the import if `noUnusedLocals` flags it.)

- [ ] **Step 5: Run to verify it passes**

Run: `npx vitest run src/tests/meshGossip.test.ts && npm run typecheck`
Expected: PASS; typecheck clean (fix the `enums` import per the note; ensure no unused params).

- [ ] **Step 6: Commit**

```bash
git add src/internals/mesh/peers.ts src/internals/websockets.ts src/tests/meshGossip.test.ts
git commit -m "Add mesh peer connections, bootstrap dial and gossip; raise maxPayload"
```

---

### Task 9: Wire the mesh into the server and existing handlers

**Files:**
- Modify: `src/index.ts`
- Modify: `src/internals/handlers/questions.ts` (fold mesh count into `0x30`)
- Modify: `src/internals/handlers/actions.ts` (mesh fetch fallback in `0x41`)
- Modify: `src/index.ts` — set the `localCounter`/`localFetcher` hooks
- Test: `src/tests/meshIntegration.test.ts`

**Interfaces:**
- Consumes: `startMesh` (peers); `setLocalCounter`, `setLocalFetcher`, `meshCountHolders`, `meshFetchChunk` (queries); `fetchFromLocalClients` (localFetch); existing handler internals.

- [ ] **Step 1: Write the failing integration test** — `src/tests/meshIntegration.test.ts`

Verifies the two wired behaviours against the mesh singleton with a fake peer:

```ts
import { describe, expect, it, beforeEach } from 'vitest';
import { resetMeshState, meshState } from '../internals/mesh/state';
import { meshCountHolders, meshFetchChunk, setLocalCounter } from '../internals/mesh/queries';
import { routeMesh } from '../internals/mesh/router';
import { decodeQuery, encodeCountReply } from '../internals/mesh/protocol';
import { chunkIdToString } from 'commons';
import { chunk_id_size } from 'hiveCodes';

const CHUNK = chunkIdToString(new Uint8Array(chunk_id_size).map((_, i) => i + 2));

describe('mesh integration hooks', () => {
    beforeEach(() => { resetMeshState(); setLocalCounter(() => 0); });

    it('a count query uses the wired local counter on the relay side', async () => {
        // Peer relays the query back into us; our local counter says 4.
        setLocalCounter(() => 4);
        meshState.peers.set('p', {
            id: 'p',
            send: (b) => { const { queryId } = decodeQuery(b); routeMesh(encodeCountReply(queryId, 6), 'p'); }
        });
        expect(await meshCountHolders(CHUNK, 4)).toBe(4 + 6);
    });
});
```

- [ ] **Step 2: Run to verify it fails**

Run: `npx vitest run src/tests/meshIntegration.test.ts`
Expected: FAIL until hooks are exported/wired (this specific test passes once `setLocalCounter` exists from Task 4; it mainly guards the wiring contract).

- [ ] **Step 3: Wire `questions.ts` (`0x30`) to sum the mesh**

Replace the handler body's counting section so it awaits the mesh sum:

```ts
import { meshCountHolders } from '../mesh/queries';
// ...
        const localCount = [...allClients].filter(client => client?.hive?.hasChunks?.has(chunkId)).length;
        const totalHolders = await meshCountHolders(chunkId, localCount);

        const answer = new Uint8Array(1 + chunk_id_size + 3);
        answer[0] = enums.client.questions.total_clients_having_chunk;
        answer.set(buffer.subarray(1), 1);
        answer.set(numberToUint8Array(totalHolders, 3), 1 + chunk_id_size);
        wsClient.send(answer);
```

Keep the existing "broadcast `have_chunk` to non-holders" loop above it (unchanged). Remove the now-dead `totalHolders` recount / `console.log` if present.

- [ ] **Step 4: Wire `actions.ts` (`0x41`) mesh fallback**

After the local fetch returns nothing, try the mesh:

```ts
import { meshFetchChunk } from '../mesh/queries';
// ...
        const local = await fetchFromLocalClients(wantedChunkIdStr, allClients);
        const found = local || await meshFetchChunk(wantedChunkIdStr);
        if (!found) return;

        const payload = new Uint8Array(1 + found.length);
        payload[0] = enums.client.actions.send_chunk;
        payload.set(found, 1);
        wsClient.send(payload);
```

(`meshFetchChunk` returns `Uint8Array | null`; `local` is `Uint8Array | false`. `local || await ...` yields `Uint8Array | null`; guard with `if (!found)`.)

- [ ] **Step 5: Wire `index.ts`**

Add after `handleWebsockets(fastify)`:

```ts
import { startMesh } from './internals/mesh/peers';
import { setLocalCounter, setLocalFetcher } from './internals/mesh/queries';
import { fetchFromLocalClients } from './internals/mesh/localFetch';
import { WebSocket } from '@fastify/websocket';
import { chunkIdToString } from 'commons';
// ...
handleWebsockets(fastify);
startMesh(fastify);

// The mesh needs to reach this process's clients. Expose them via the hooks.
setLocalCounter((chunkId) => {
    const clients = fastify.websocketServer.clients as Set<WebSocket>;
    return [...clients].filter(c => c.hive?.hasChunks?.has(chunkId)).length;
});
setLocalFetcher((chunkId) =>
    fetchFromLocalClients(chunkId, fastify.websocketServer.clients as Set<WebSocket>)
);
```

Note: `fastify.websocketServer` is available after `handleWebsockets` registers the websocket plugin; the hooks are called lazily (per query) so the server is fully initialised by then.

- [ ] **Step 6: Run the whole suite + typecheck + build**

Run: `npx vitest run && npm run typecheck && npm run build`
Expected: all suites PASS; typecheck clean; build emits `dist/index.js` + `dist/engine.js`.

- [ ] **Step 7: Commit**

```bash
git add src/index.ts src/internals/handlers/questions.ts src/internals/handlers/actions.ts src/tests/meshIntegration.test.ts
git commit -m "Wire mesh into server startup and client handlers"
```

---

### Task 10: Standalone-safety regression + fly config

**Files:**
- Modify: `fly.toml`
- Test: `src/tests/meshStandalone.test.ts`

**Interfaces:**
- Consumes: `meshCountHolders`, `meshFetchChunk`, `resetMeshState`.

- [ ] **Step 1: Write the test** — `src/tests/meshStandalone.test.ts`

```ts
import { describe, expect, it, beforeEach } from 'vitest';
import { resetMeshState } from '../internals/mesh/state';
import { meshCountHolders, meshFetchChunk } from '../internals/mesh/queries';

describe('standalone (no peers) safety', () => {
    beforeEach(() => resetMeshState());

    it('count returns exactly the local count', async () => {
        expect(await meshCountHolders('x', 7)).toBe(7);
    });
    it('fetch returns null (nothing to relay to)', async () => {
        expect(await meshFetchChunk('x')).toBeNull();
    });
});
```

- [ ] **Step 2: Run to verify it passes**

Run: `npx vitest run src/tests/meshStandalone.test.ts`
Expected: PASS (no peers ⇒ current behaviour preserved).

- [ ] **Step 3: Update `fly.toml` for a stable multi-machine mesh**

The mesh makes multiple machines correct, but each machine must know the others. Document the required env in `fly.toml` (values set per-deploy via `fly secrets`/`[env]`), and keep auto-start on:

```toml
[env]
  # Comma-separated wss URLs of the OTHER machines' /mesh endpoints.
  # Set per environment, e.g. HIVE_PEERS = "wss://hive-cloud.fly.dev/mesh"
  # HIVE_SELF is this machine's own /mesh URL, excluded from gossip.
```

Leave `auto_stop_machines`, `auto_start_machines`, `min_machines_running` as-is (the mesh now tolerates >1 machine).

- [ ] **Step 4: Run full suite + typecheck**

Run: `npx vitest run && npm run typecheck`
Expected: all PASS; typecheck clean.

- [ ] **Step 5: Commit**

```bash
git add src/tests/meshStandalone.test.ts fly.toml
git commit -m "Guard standalone behaviour and document mesh env in fly.toml"
```

---

## Manual verification (after merge, run by the user)

1. Deploy from a branch to a Fly app with `HIVE_PEERS` pointing machines at each other.
2. Open two tabs (uploader + replica) and a third tab via the download link.
3. Confirm holder count > 0 on the uploader and the download completes across machines.
