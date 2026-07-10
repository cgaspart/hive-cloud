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
