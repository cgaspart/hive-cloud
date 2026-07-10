import { WebSocket } from '@fastify/websocket';
import { chunkIdToString } from 'commons';
import { categories, chunk_id_size, chunk_start_redundancy, enums } from 'hiveCodes';
import { fetchFromLocalClients } from '../mesh/localFetch';
import { meshFetchChunk } from '../mesh/queries';

const actionsSet = new Set(Object.values(enums.client.actions));

export function isAction(type: number) {
    return (type & 0xF0) === categories.client.actions && actionsSet.has(type);
}

export const clientActionsHandlers = {
    async [enums.client.actions.broadcast_chunk](buffer: Uint8Array, _wsClient: WebSocket, allClients: Set<WebSocket>) {
        let askedTo = 0;

        buffer[0] = enums.server.actions.store_chunk;
        
        for (const client of allClients) {
            if (askedTo > chunk_start_redundancy) return;
            if (!client.hive) continue;

            const clientHasCapacity = ((client.hive.totalStorage || 0) - (client.hive.usedStorage || 0)) > 0;
            if (!clientHasCapacity) continue;

            client.send(buffer);
            askedTo++;
            await new Promise(res => setTimeout(res, 50));
        }
    },
    async [enums.client.actions.send_chunk](buffer: Uint8Array, wsClient: WebSocket, allClients: Set<WebSocket>) {
        const wantedChunkId = buffer.subarray(1, 1 + chunk_id_size);
        const wantedChunkIdStr = chunkIdToString(wantedChunkId);

        const local = await fetchFromLocalClients(wantedChunkIdStr, allClients);
        const found = local || await meshFetchChunk(wantedChunkIdStr);
        if (!found) return;

        const payload = new Uint8Array(1 + found.length);
        payload[0] = enums.client.actions.send_chunk;
        payload.set(found, 1);
        wsClient.send(payload);
    }
};