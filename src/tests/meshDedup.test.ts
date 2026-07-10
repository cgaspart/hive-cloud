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
