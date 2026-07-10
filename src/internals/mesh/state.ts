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
