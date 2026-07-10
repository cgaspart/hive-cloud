import { describe, expect, it } from 'vitest';
import { enums, categories, mesh_query_id_size, mesh_ttl_default, chunk_id_size, chunk_header_size, chunk_size } from 'hiveCodes';
import {
    encodeQuery, decodeQuery, encodeCountReply, decodeCountReply,
    encodeFetchReply, decodeFetchReply, encodePeerList, decodePeerList,
    encodePeerHello, decodePeerHello, qidToString
} from '../internals/mesh/protocol';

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
