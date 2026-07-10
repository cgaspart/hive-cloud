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
