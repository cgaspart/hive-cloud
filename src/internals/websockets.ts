import { FastifyInstance } from 'fastify'
import websocket, { WebSocket } from '@fastify/websocket';
import { routeWs } from './router';
import { chunk_header_size, chunk_id_size, chunk_size, mesh_query_id_size } from 'hiveCodes';

export function handleWebsockets(fastify: FastifyInstance) {
    fastify.register(websocket, {
        options: {
            maxPayload: 1 + mesh_query_id_size + chunk_id_size + chunk_header_size + chunk_size
        }
    });

    fastify.register(async function (fastify) {
        fastify.get('/hive', { websocket: true }, (socket) => {
            socket.hive = {
                sentInformations: false,
                hasChunks: new Set()
            };

            socket.on('message', async (buffer: Buffer) => {
                if (!(buffer instanceof Buffer)) {
                    console.log("not binary", buffer);
                    return;
                }

                await routeWs(buffer, socket, fastify.websocketServer.clients as Set<WebSocket>);
            });
        });
    });
}