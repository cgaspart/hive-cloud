import { randomBytes } from "crypto";
import { enums, mesh_count_timeout, mesh_fetch_timeout, mesh_ttl_default } from "hiveCodes";
import { chunkIdToString, stringToChunkId } from "commons";
import { meshState, peersExcept, alreadySeen, PendingCount, PendingFetch } from "./state";
import { encodeQuery, encodeCountReply, encodeFetchReply, qidToString } from "./protocol";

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

// How to fetch a chunk THIS server holds locally. Wired at startup (Task 9);
// defaults to "not found" so the mesh modules stay unit-testable in isolation.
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
