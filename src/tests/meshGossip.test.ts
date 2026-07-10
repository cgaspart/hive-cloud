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
