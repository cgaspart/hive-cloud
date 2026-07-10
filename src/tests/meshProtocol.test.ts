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
