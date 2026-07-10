import { WebSocket } from '@fastify/websocket';
import { OPEN } from 'ws';
import { chunk_id_size, enums } from 'hiveCodes';
import { stringToChunkId } from 'commons';
import { expectChunk, validatedChunks } from '../chunksRelay';

// Ask this server's own clients for a chunk, validate via majority vote, and return
// [ chunkId(34) | header(8) | data ] — or false if no local client holds it / it times out.
export async function fetchFromLocalClients(
    wantedChunkIdStr: string,
    allClients: Set<WebSocket>
): Promise<Uint8Array | false> {
    const wantedChunkId = stringToChunkId(wantedChunkIdStr);

    const askClientPayload = new Uint8Array(1 + chunk_id_size);
    askClientPayload[0] = enums.server.questions.have_chunk_and_send;
    askClientPayload.set(wantedChunkId, 1);

    const holders = [...allClients].filter(
        (client) => client.readyState === OPEN && client.hive?.hasChunks?.has(wantedChunkIdStr)
    );
    if (holders.length === 0) return false;

    validatedChunks[wantedChunkIdStr] = false;
    const deadline = setTimeout(() => { delete validatedChunks[wantedChunkIdStr]; }, 20_000);

    expectChunk(wantedChunkIdStr, holders.length);
    for (const client of holders) {
        client.send(askClientPayload);
        await new Promise(res => setTimeout(res, 50));
    }

    const wantedChunk: Uint8Array | false = await new Promise(async res => {
        while (validatedChunks[wantedChunkIdStr] === false) {
            await new Promise(t => setTimeout(t, 100));
        }
        res(validatedChunks[wantedChunkIdStr] || false);
    });
    clearTimeout(deadline);
    delete validatedChunks[wantedChunkIdStr];

    // validatedChunks stores the chunk WITHOUT its id (chunksRelay.relayReceivedChunk
    // stores chunk.subarray(chunk_id_size)), i.e. header(8)+data. Prefix the id back on.
    if (!wantedChunk) return false;
    const withId = new Uint8Array(chunk_id_size + wantedChunk.length);
    withId.set(wantedChunkId, 0);
    withId.set(wantedChunk, chunk_id_size);
    return withId;
}
