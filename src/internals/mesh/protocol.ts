import { chunk_header_size, chunk_id_size, chunk_size, enums, mesh_query_id_size } from "hiveCodes";
import { numberToUint8Array, uint8ArrayToNumber } from "../bitwise";

const QID = mesh_query_id_size;
const enc = new TextEncoder();
const dec = new TextDecoder();

export function qidToString(qid: Uint8Array): string {
    let s = "";
    for (let a = 0; a < qid.length; a++) s += (qid[a]! < 16 ? "0" : "") + qid[a]!.toString(16);
    return s;
}

export function encodePeerHello(serverId: Uint8Array): Uint8Array {
    const f = new Uint8Array(1 + serverId.length);
    f[0] = enums.mesh.peer_hello;
    f.set(serverId, 1);
    return f;
}

export function decodePeerHello(frame: Uint8Array): Uint8Array {
    return frame.subarray(1, 1 + QID);
}

export function encodePeerList(addresses: string[]): Uint8Array {
    const parts = addresses.map(a => enc.encode(a));
    let size = 1 + 2;
    for (const p of parts) size += 2 + p.length;
    const f = new Uint8Array(size);
    f[0] = enums.mesh.peer_list;
    f.set(numberToUint8Array(addresses.length, 2), 1);
    let cursor = 3;
    for (const p of parts) {
        f.set(numberToUint8Array(p.length, 2), cursor);
        cursor += 2;
        f.set(p, cursor);
        cursor += p.length;
    }
    return f;
}

export function decodePeerList(frame: Uint8Array): string[] {
    const count = uint8ArrayToNumber(frame.subarray(1, 3));
    const out: string[] = [];
    let cursor = 3;
    for (let i = 0; i < count; i++) {
        const len = uint8ArrayToNumber(frame.subarray(cursor, cursor + 2));
        cursor += 2;
        out.push(dec.decode(frame.subarray(cursor, cursor + len)));
        cursor += len;
    }
    return out;
}

export function encodeQuery(op: number, queryId: Uint8Array, ttl: number, chunkId: Uint8Array): Uint8Array {
    const f = new Uint8Array(1 + QID + 1 + chunk_id_size);
    f[0] = op;
    f.set(queryId, 1);
    f[1 + QID] = ttl;
    f.set(chunkId, 1 + QID + 1);
    return f;
}

export function decodeQuery(frame: Uint8Array): { queryId: Uint8Array; ttl: number; chunkId: Uint8Array } {
    return {
        queryId: frame.subarray(1, 1 + QID),
        ttl: frame[1 + QID]!,
        chunkId: frame.subarray(1 + QID + 1, 1 + QID + 1 + chunk_id_size)
    };
}

export function encodeCountReply(queryId: Uint8Array, count: number): Uint8Array {
    const f = new Uint8Array(1 + QID + 4);
    f[0] = enums.mesh.count_reply;
    f.set(queryId, 1);
    f.set(numberToUint8Array(count, 4), 1 + QID);
    return f;
}

export function decodeCountReply(frame: Uint8Array): { queryId: Uint8Array; count: number } {
    return {
        queryId: frame.subarray(1, 1 + QID),
        count: uint8ArrayToNumber(frame.subarray(1 + QID, 1 + QID + 4))
    };
}

export function encodeFetchReply(queryId: Uint8Array, storedChunkWithId: Uint8Array): Uint8Array {
    const f = new Uint8Array(1 + QID + chunk_id_size + chunk_header_size + chunk_size);
    f[0] = enums.mesh.fetch_reply;
    f.set(queryId, 1);
    f.set(storedChunkWithId, 1 + QID);
    return f;
}

export function decodeFetchReply(frame: Uint8Array): { queryId: Uint8Array; storedChunkWithId: Uint8Array } {
    return {
        queryId: frame.subarray(1, 1 + QID),
        storedChunkWithId: frame.subarray(1 + QID)
    };
}
