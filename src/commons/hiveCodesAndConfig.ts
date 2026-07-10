export const chunk_size = 1_048_576;
export const chunk_header_size = 8; // [ totalChunks(2) | totalBytes(5) | encrypted(1) ]
export const chunk_id_size = 34;
export const chunk_infos_size = chunk_header_size + chunk_id_size;
export const chunk_state_treshold = 5;

export const chunk_redundancy = 10;
export const chunk_start_redundancy = 20;

export const mesh_query_id_size = 16;
export const mesh_ttl_default = 4;
export const mesh_count_timeout = 4000;
export const mesh_fetch_timeout = 20000;
export const mesh_gossip_interval = 10000;
export const seen_query_ttl = 30000;

export const enums = {
    client: {
        questions: {
            total_clients_having_chunk: 0x30,
        },
        actions: {
            broadcast_chunk: 0x40,
            send_chunk: 0x41
        },
        infos: 0x50
    },
    server: {
        questions: {
            have_chunk_and_send: 0x00,
            have_chunk: 0x01
        },
        actions: {
            store_chunk: 0x10
        },
        infos: 0x20
    },
    mesh: {
        peer_hello: 0x60,
        peer_list: 0x61,
        query_count: 0x62,
        count_reply: 0x63,
        query_fetch: 0x64,
        fetch_reply: 0x65
    }
}

export const categories = {
    client: {
        questions: 0x30,
        actions: 0x40,
        infos: 0x50
    },
    server: {
        questions: 0x00,
        actions: 0x10,
        infos: 0x20
    },
    mesh: 0x60
};