import { enums } from "hiveCodes";
import { alreadySeen } from "./state";
import { decodeQuery, decodeCountReply, encodeCountReply, qidToString } from "./protocol";
import { handleQueryCount, receiveCountReply } from "./queries";
import { meshState } from "./state";

export function routeMesh(frame: Uint8Array, fromId: string): void {
    const op = frame[0];

    if (op === enums.mesh.query_count) {
        const { queryId, ttl, chunkId } = decodeQuery(frame);
        // Loop guard: a re-seen query is answered with 0 so it isn't counted twice.
        if (alreadySeen(qidToString(queryId))) {
            meshState.peers.get(fromId)?.send(encodeCountReply(queryId, 0));
            return;
        }
        handleQueryCount(queryId, ttl, chunkId, fromId);
        return;
    }

    if (op === enums.mesh.count_reply) {
        const { queryId, count } = decodeCountReply(frame);
        receiveCountReply(queryId, count);
        return;
    }
}
