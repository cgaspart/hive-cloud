import { describe, expect, it, vi } from 'vitest';
import { OPEN } from 'ws';
import { enums } from 'hiveCodes';
import { broadcastHiveInformations } from '../internals/informations';
import { fetchFromLocalClients } from '../internals/mesh/localFetch';

// Mesh sockets (peers connected on /mesh) share the same `fastify.websocketServer.clients`
// Set as storage clients (connected on /hive), but never get `.hive` set. Hive-side code
// that iterates that Set must skip mesh sockets rather than throw on `client.hive.<x>`.

describe('mesh client isolation', () => {
    it('broadcastHiveInformations skips mesh sockets and only informs storage clients', async () => {
        const storageSent: Uint8Array[] = [];
        const storageClient = {
            readyState: OPEN,
            hive: { sentInformations: false, hasChunks: new Set<string>() },
            send: (payload: Uint8Array) => storageSent.push(payload)
        };

        const meshSent: Uint8Array[] = [];
        const meshSocket = {
            readyState: OPEN,
            send: (payload: Uint8Array) => meshSent.push(payload)
        };

        const clients = new Set<any>([storageClient, meshSocket]);
        const fastify = { websocketServer: { clients } } as any;

        await expect(broadcastHiveInformations(fastify)).resolves.not.toThrow();

        expect(meshSent.length).toBe(0);
        expect(storageSent.length).toBe(1);
        expect(storageSent[0]![0]).toBe(enums.server.infos);
        expect(storageClient.hive.sentInformations).toBe(false);
    });

    it('fetchFromLocalClients resolves false without throwing when a mesh socket is mixed in', async () => {
        const meshSocket = {
            readyState: OPEN,
            send: vi.fn()
        };
        const nonHolderStorageClient = {
            readyState: OPEN,
            hive: { hasChunks: new Set<string>() },
            send: vi.fn()
        };

        const clients = new Set<any>([meshSocket, nonHolderStorageClient]);

        await expect(fetchFromLocalClients('a'.repeat(68), clients)).resolves.toBe(false);
    });
});
