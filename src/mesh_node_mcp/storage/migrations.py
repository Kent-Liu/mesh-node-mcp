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

MIGRATIONS: tuple[str, ...] = (_V1, _V2)
