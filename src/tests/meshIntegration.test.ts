import { describe, expect, it, beforeEach } from 'vitest';
import { resetMeshState, meshState } from '../internals/mesh/state';
import { meshCountHolders, setLocalCounter } from '../internals/mesh/queries';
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
