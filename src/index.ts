import Fastify from 'fastify'
import { WebSocket } from '@fastify/websocket';
import { serveStaticFiles } from './serveStaticFiles';
import { handleWebsockets } from './internals/websockets';
import { broadcastHiveInformations } from './internals/informations';
import { startMesh } from './internals/mesh/peers';
import { setLocalCounter, setLocalFetcher } from './internals/mesh/queries';
import { fetchFromLocalClients } from './internals/mesh/localFetch';

if (!process.env['PORT']) {
  throw "No PORT Env";
}

const fastify = Fastify({
  logger: true
});

handleWebsockets(fastify);
startMesh(fastify);

// The mesh needs to reach this process's clients. Expose them via the hooks.
// Both hooks run inside mesh query handling (relay side), so they must never
// throw/reject — a misbehaving client-side accessor must not take down a
// peer's query loop or leave a pending mesh promise unsettled.
setLocalCounter((chunkId) => {
  try {
    const clients = fastify.websocketServer.clients as Set<WebSocket>;
    return [...clients].filter(c => c.hive?.hasChunks?.has(chunkId)).length;
  } catch {
    return 0;
  }
});
setLocalFetcher(async (chunkId) => {
  try {
    const clients = fastify.websocketServer.clients as Set<WebSocket>;
    return await fetchFromLocalClients(chunkId, clients);
  } catch {
    return false;
  }
});

serveStaticFiles(fastify);

fastify.listen({
  host: '0.0.0.0',
  port: parseInt(process.env['PORT']!)
}, (err) => {
  if (err) {
    throw err;
  }
  setInterval(() => {
    broadcastHiveInformations(fastify);
  }, 3000);
});