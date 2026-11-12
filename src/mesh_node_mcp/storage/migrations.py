"""Schema migrations, applied in order. Released entries must never be edited."""

from __future__ import annotations

_V1 = """
CREATE TABLE messages (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    gateway_id    TEXT    NOT NULL,
    direction     TEXT    NOT NULL CHECK (direction IN ('in', 'out')),
    packet_id     INTEGER,
    from_num      INTEGER NOT NULL,
    to_num        INTEGER NOT NULL,
    channel_index INTEGER NOT NULL,
    text          TEXT    NOT NULL,
    time          INTEGER NOT NULL,
    rx_snr        REAL,
    rx_rssi       INTEGER,
    hop_start     INTEGER,
    hop_limit     INTEGER,
    via_mqtt      INTEGER NOT NULL DEFAULT 0,
    delivery      TEXT,
    error_reason  TEXT,
    principal     TEXT
);

-- Nodes resend stored messages when a client reconnects; the same packet must be kept once.
CREATE UNIQUE INDEX messages_incoming_packet
    ON messages (gateway_id, from_num, packet_id)
    WHERE direction = 'in' AND packet_id IS NOT NULL;

CREATE INDEX messages_by_time ON messages (gateway_id, time);

CREATE TABLE audit_log (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    time        INTEGER NOT NULL,
    principal   TEXT,
    action      TEXT    NOT NULL,
    gateway_id  TEXT,
    target      TEXT,
    parameters  TEXT,
    outcome     TEXT    NOT NULL CHECK (outcome IN ('success', 'failure', 'rejected')),
    detail      TEXT
);

CREATE INDEX audit_log_by_time ON audit_log (time);
"""

_V2 = """
-- Gateways added through MCP; gateways from the configuration file are not stored.
CREATE TABLE gateways (
    id          TEXT    PRIMARY KEY,
    transport   TEXT    NOT NULL CHECK (transport IN ('tcp', 'serial')),
    host        TEXT,
    port        INTEGER,
    device      TEXT,
    read_only   INTEGER NOT NULL DEFAULT 0,
    created_at  INTEGER NOT NULL,
    principal   TEXT
);
"""

_V3 = """
-- Node configuration snapshots. `data` holds the protobuf-encoded parts and
-- therefore secrets: the private key, Wi-Fi password, channel keys, MQTT password.
CREATE TABLE config_backups (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at  INTEGER NOT NULL,
    gateway_id  TEXT    NOT NULL,
    node_num    INTEGER NOT NULL,
    node_id     TEXT    NOT NULL,
    long_name   TEXT,
    firmware    TEXT,
    note        TEXT,
    principal   TEXT,
    data        TEXT    NOT NULL
);

CREATE INDEX config_backups_by_node ON config_backups (node_num, created_at);
"""

_V4 = """
ALTER TABLE gateways ADD COLUMN restart TEXT NOT NULL DEFAULT 'unless-stopped';

-- A row means the gateway was stopped through MCP and stays down until it is
-- started again, including after a service restart. Gateways from the
-- configuration file have no row in `gateways`, so this state needs its own
-- table. A gateway left down by the 'no' restart policy is not stored: the
-- policy says to connect once per service start.
CREATE TABLE gateway_stops (
    gateway_id  TEXT    PRIMARY KEY,
    stopped_at  INTEGER NOT NULL,
    principal   TEXT
);
"""

_V5 = """
-- Nodes whose packets are kept for trend queries (W-1). The list belongs to a
-- gateway; gateways from the configuration file are not in `gateways`, so this
-- is not a foreign key.
CREATE TABLE watch_list (
    gateway_id  TEXT    NOT NULL,
    node_num    INTEGER NOT NULL,
    node_id     TEXT    NOT NULL,
    label       TEXT,
    created_at  INTEGER NOT NULL,
    principal   TEXT,
    PRIMARY KEY (gateway_id, node_num)
);

-- What was received from a watched node (W-2). `payload` holds the decoded
-- contents as JSON keyed by field name, deliberately not one column per metric:
-- telemetry gains fields and moves metrics between its variants as firmware
-- evolves, and queries by field name stay continuous across such a change.
CREATE TABLE node_samples (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    gateway_id    TEXT    NOT NULL,
    node_num      INTEGER NOT NULL,
    time          INTEGER NOT NULL,
    kind          TEXT    NOT NULL,
    variant       TEXT,
    packet_id     INTEGER,
    rx_snr        REAL,
    rx_rssi       INTEGER,
    hops          INTEGER,
    channel_index INTEGER,
    via_mqtt      INTEGER NOT NULL DEFAULT 0,
    payload       TEXT    NOT NULL
);

-- Nodes resend buffered packets when a client reconnects. Packet ids are random
-- 32-bit values, so over a long retention two unrelated packets can collide and
-- the later one is dropped; losing one sample of a trend is the cheaper trade.
CREATE UNIQUE INDEX node_samples_packet
    ON node_samples (gateway_id, node_num, kind, packet_id)
    WHERE packet_id IS NOT NULL;

CREATE INDEX node_samples_by_node ON node_samples (gateway_id, node_num, time);
CREATE INDEX node_samples_by_time ON node_samples (time);
"""

_V6 = """
-- One webhook endpoint per token (E-1). The secret signs every notification,
-- so it has to be kept as is; no tool returns it.
CREATE TABLE webhook_endpoints (
    principal             TEXT    PRIMARY KEY,
    url                   TEXT    NOT NULL,
    secret                TEXT    NOT NULL,
    created_at            INTEGER NOT NULL,
    updated_at            INTEGER NOT NULL,
    last_attempt_at       INTEGER,
    last_success_at       INTEGER,
    last_status           INTEGER,
    last_error            TEXT,
    consecutive_failures  INTEGER NOT NULL DEFAULT 0
);

-- A channel subscription has channel_index; a direct message subscription has
-- none and may be limited to one sender with from_num.
CREATE TABLE webhook_subscriptions (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    principal      TEXT    NOT NULL REFERENCES webhook_endpoints (principal) ON DELETE CASCADE,
    gateway_id     TEXT    NOT NULL,
    kind           TEXT    NOT NULL CHECK (kind IN ('channel', 'direct')),
    channel_index  INTEGER,
    from_num       INTEGER,
    created_at     INTEGER NOT NULL
);

CREATE UNIQUE INDEX webhook_subscriptions_unique ON webhook_subscriptions (
    principal, gateway_id, kind, IFNULL(channel_index, -1), IFNULL(from_num, -1)
);

-- Notifications given up on (E-9). Not tied to the endpoint: the log stays
-- readable after the endpoint is removed, until it expires.
CREATE TABLE webhook_failures (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    principal    TEXT    NOT NULL,
    time         INTEGER NOT NULL,
    event        TEXT    NOT NULL,
    delivery_id  TEXT    NOT NULL,
    gateway_id   TEXT,
    message_id   INTEGER,
    host         TEXT    NOT NULL,
    attempts     INTEGER NOT NULL,
    status       INTEGER,
    error        TEXT
);

CREATE INDEX webhook_failures_by_principal ON webhook_failures (principal, time);
"""

_V7 = """
-- Value of an Authorization header sent with every notification, for receivers
-- that authenticate with a token rather than the signature. Kept like the secret.
ALTER TABLE webhook_endpoints ADD COLUMN authorization TEXT;
"""

_V8 = """
-- Remote nodes administered or probed through a gateway (F-28). Trust is given
-- to the gateway node's key pair, so rows are keyed by its node number and
-- public key rather than by the gateway id.
CREATE TABLE remote_nodes (
    gateway_num      INTEGER NOT NULL,
    gateway_key      TEXT    NOT NULL,
    node_num         INTEGER NOT NULL,
    node_id          TEXT    NOT NULL,
    long_name        TEXT,
    trust            TEXT    NOT NULL CHECK (trust IN ('trusted', 'not_trusted', 'unknown')),
    firmware         TEXT,
    hw_model         TEXT,
    role             TEXT,
    last_probe_at    INTEGER,
    last_success_at  INTEGER,
    last_error       TEXT,
    last_error_at    INTEGER,
    PRIMARY KEY (gateway_num, gateway_key, node_num)
);

-- Shadow copy of remote nodes' favorites (F-35), owned by the node rather than
-- a gateway. is_favorite = 0 keeps a removal made through the service.
CREATE TABLE remote_favorites (
    node_num      INTEGER NOT NULL,
    favorite_num  INTEGER NOT NULL,
    is_favorite   INTEGER NOT NULL,
    source        TEXT    NOT NULL CHECK (source IN ('direct', 'service', 'auto_admin')),
    state         TEXT    NOT NULL
                  CHECK (state IN ('confirmed', 'accepted', 'unconfirmed', 'inferred')),
    updated_at    INTEGER NOT NULL,
    gateway_id    TEXT,
    principal     TEXT,
    PRIMARY KEY (node_num, favorite_num)
);

-- When each node's favorites were last read from its own NodeDB.
CREATE TABLE remote_favorite_snapshots (
    node_num    INTEGER PRIMARY KEY,
    taken_at    INTEGER NOT NULL,
    gateway_id  TEXT    NOT NULL
);
"""

_V9 = """
-- Packets received from every node, counted per gateway, node and ten-minute
-- bucket by the path they took. Only counts are kept, so the table stays small
-- however busy the mesh is.
CREATE TABLE arrival_buckets (
    gateway_id  TEXT    NOT NULL,
    node_num    INTEGER NOT NULL,
    bucket      INTEGER NOT NULL,
    lora        INTEGER NOT NULL DEFAULT 0,
    mqtt        INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (gateway_id, node_num, bucket)
) WITHOUT ROWID;

CREATE INDEX arrival_buckets_by_bucket ON arrival_buckets (bucket);
"""

_V10 = """
-- Last known long name of a watched node, so the list can still name a node
-- that has dropped out of the gateway's NodeDB.
ALTER TABLE watch_list ADD COLUMN long_name TEXT;
"""

_V11 = """
-- Background batches of traceroutes or telemetry requests (C-7). `nodes` holds
-- the targets as JSON in the order they are probed. A job still marked running
-- when the service starts was cut off by a restart.
CREATE TABLE probe_jobs (
    id              TEXT    PRIMARY KEY,
    gateway_id      TEXT    NOT NULL,
    operation       TEXT    NOT NULL,
    telemetry_type  TEXT,
    timeout_seconds INTEGER NOT NULL,
    nodes           TEXT    NOT NULL,
    state           TEXT    NOT NULL,
    detail          TEXT,
    principal       TEXT,
    created_at      INTEGER NOT NULL,
    finished_at     INTEGER
);

CREATE INDEX probe_jobs_by_gateway ON probe_jobs (gateway_id, created_at);

-- One row per traceroute or telemetry request, from the single-shot tools and
-- from jobs alike, including the ones nobody answered: the audit log only says
-- that something was sent, while success rates need every attempt. Rows with
-- outcome not_sent belong to a job and never reached the mesh.
CREATE TABLE probes (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    gateway_id      TEXT    NOT NULL,
    node_num        INTEGER NOT NULL,
    node_id         TEXT    NOT NULL,
    operation       TEXT    NOT NULL,
    telemetry_type  TEXT,
    job_id          TEXT,
    principal       TEXT,
    sent_at         INTEGER NOT NULL,
    finished_at     INTEGER NOT NULL,
    outcome         TEXT    NOT NULL,
    error_reason    TEXT,
    waited_seconds  REAL,
    elapsed_seconds REAL,
    hops_towards    INTEGER,
    hops_back       INTEGER,
    weakest_snr     REAL,
    result          TEXT
);

CREATE INDEX probes_by_node ON probes (gateway_id, node_num, sent_at);
CREATE INDEX probes_by_job ON probes (job_id) WHERE job_id IS NOT NULL;
CREATE INDEX probes_by_time ON probes (sent_at);
"""

_V12 = """
-- Read-back jobs after a remote write that restarts the node: what to read and
-- the values expected there, as JSON. Secret values are kept only as SHA-256
-- fingerprints.
ALTER TABLE probe_jobs ADD COLUMN readback TEXT;
"""

MIGRATIONS: tuple[str, ...] = (
    _V1,
    _V2,
    _V3,
    _V4,
    _V5,
    _V6,
    _V7,
    _V8,
    _V9,
    _V10,
    _V11,
    _V12,
)
