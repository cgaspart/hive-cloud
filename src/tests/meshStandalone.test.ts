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
