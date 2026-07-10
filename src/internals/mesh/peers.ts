import { FastifyInstance } from 'fastify';
import { WebSocket as WsClient } from 'ws';
import { randomBytes } from 'crypto';
import { enums, mesh_gossip_interval } from 'hiveCodes';
import { meshState, Peer } from './state';
import { routeMesh } from './router';
import { encodePeerHello, decodePeerHello, encodePeerList, decodePeerList, qidToString } from './protocol';

export function mergePeerAddresses(addresses: string[], selfAddress: string): string[] {
    const added: string[] = [];
    for (const addr of addresses) {
        if (addr === selfAddress || meshState.knownPeers.has(addr)) continue;
        meshState.knownPeers.add(addr);
        added.push(addr);
    }
    return added;
}

// Register a peer connection (either direction) once we know its serverId.
function registerPeer(id: string, send: (bytes: Uint8Array) => void): Peer {
    const peer: Peer = { id, send };
    meshState.peers.set(id, peer);
    return peer;
}

// Minimal structural type shared by @fastify/websocket sockets (incoming /mesh
// connections) and the `ws` package's WebSocket client (outgoing dials).
type MeshSocket = {
    send: (data: Uint8Array) => void;
    on: (event: string, cb: (data: Buffer) => void) => void;
};

let selfAddress = '';
function currentSelfAddress(): string { return selfAddress; }

function attachSocket(ws: MeshSocket, selfHelloSent: boolean): void {
    let peerId: string | null = null;
    if (!selfHelloSent) ws.send(encodePeerHello(meshState.serverId));
    ws.on('message', (data: Buffer) => {
        const frame = new Uint8Array(data);
        if (frame[0] === enums.mesh.peer_hello) {
            const helloId = qidToString(decodePeerHello(frame));
            if (helloId === qidToString(meshState.serverId)) return; // self; ignore
            peerId = helloId;
            registerPeer(peerId, (bytes) => ws.send(bytes));
            ws.send(encodePeerList([...meshState.knownPeers]));
            return;
        }
        if (frame[0] === enums.mesh.peer_list) {
            mergePeerAddresses(decodePeerList(frame), currentSelfAddress());
            return;
        }
        if (peerId) routeMesh(frame, peerId);
    });
    ws.on('close', () => { if (peerId) meshState.peers.delete(peerId); });
    ws.on('error', () => { if (peerId) meshState.peers.delete(peerId); });
}

function dial(address: string): void {
    const ws = new WsClient(address);
    ws.binaryType = 'arraybuffer';
    ws.on('open', () => { ws.send(encodePeerHello(meshState.serverId)); });
    attachSocket(ws as unknown as MeshSocket, true);
    ws.on('close', () => setTimeout(() => { if (meshState.knownPeers.has(address)) dial(address); }, 3000));
}

export function startMesh(fastify: FastifyInstance): void {
    meshState.serverId = new Uint8Array(randomBytes(16));
    selfAddress = process.env['HIVE_SELF'] ?? '';

    fastify.register(async function (f) {
        f.get('/mesh', { websocket: true }, (socket) => { attachSocket(socket as unknown as MeshSocket, false); });
    });

    const bootstrap = (process.env['HIVE_PEERS'] ?? '').split(',').map(s => s.trim()).filter(Boolean);
    for (const addr of bootstrap) meshState.knownPeers.add(addr);
    for (const addr of bootstrap) dial(addr);

    setInterval(() => {
        const list = encodePeerList([...meshState.knownPeers]);
        for (const p of meshState.peers.values()) p.send(list);
        // Dial any known peer we're not yet connected to (best-effort mesh fill).
        for (const addr of meshState.knownPeers) dial(addr);
    }, mesh_gossip_interval);
}
