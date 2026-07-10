import { describe, expect, it, beforeEach } from 'vitest';
import { meshState, alreadySeen, sweepSeen, peersExcept, resetMeshState } from '../internals/mesh/state';

describe('mesh state', () => {
    beforeEach(() => resetMeshState());

    it('dedups a query id and records it on first sight', () => {
        expect(alreadySeen('abc')).toBe(false);
        expect(alreadySeen('abc')).toBe(true);
    });

    it('sweeps expired seen entries', () => {
        alreadySeen('old');
        meshState.seenQueries.set('old', 1); // expiry far in the past
        sweepSeen(1_000_000);
        expect(meshState.seenQueries.has('old')).toBe(false);
    });

    it('lists peers except one', () => {
        meshState.peers.set('a', { id: 'a', send: () => {} });
        meshState.peers.set('b', { id: 'b', send: () => {} });
        expect(peersExcept('a').map(p => p.id)).toEqual(['b']);
        expect(peersExcept().map(p => p.id).sort()).toEqual(['a', 'b']);
    });
});
