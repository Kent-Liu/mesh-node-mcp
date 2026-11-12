from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from typing import Any, Literal

type Direction = Literal["in", "out"]
type AuditOutcome = Literal["success", "failure", "rejected"]


@dataclass(frozen=True, slots=True)
class MessageRecord:
    gateway_id: str
    direction: Direction
    packet_id: int | None
    from_num: int
    to_num: int
    channel_index: int
    text: str
    time: int
    rx_snr: float | None = None
    rx_rssi: int | None = None
    hop_start: int | None = None
    hop_limit: int | None = None
    via_mqtt: bool = False
    delivery: str | None = None
    error_reason: str | None = None
    principal: str | None = None
    id: int | None = None


@dataclass(frozen=True, slots=True)
class MessageQuery:
    gateway_id: str
    channel_index: int | None = None
    node_num: int | None = None
    direction: Direction | None = None
    since: int | None = None
    limit: int = 50


def insert_message(conn: sqlite3.Connection, record: MessageRecord) -> int | None:
    """Insert a message; returns None when an identical incoming packet is already stored."""
    cursor = conn.execute(
        """
        INSERT OR IGNORE INTO messages (
            gateway_id, direction, packet_id, from_num, to_num, channel_index, text, time,
            rx_snr, rx_rssi, hop_start, hop_limit, via_mqtt, delivery, error_reason, principal
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            record.gateway_id,
            record.direction,
            record.packet_id,
            record.from_num,
            record.to_num,
            record.channel_index,
            record.text,
            record.time,
            record.rx_snr,
            record.rx_rssi,
            record.hop_start,
            record.hop_limit,
            int(record.via_mqtt),
            record.delivery,
            record.error_reason,
            record.principal,
        ),
    )
    return cursor.lastrowid if cursor.rowcount == 1 else None


def update_delivery(
    conn: sqlite3.Connection, message_id: int, delivery: str, error_reason: str | None
) -> None:
    conn.execute(
        "UPDATE messages SET delivery = ?, error_reason = ? WHERE id = ?",
        (delivery, error_reason, message_id),
    )


def query_messages(conn: sqlite3.Connection, query: MessageQuery) -> list[MessageRecord]:
    clauses = ["gateway_id = ?"]
    params: list[Any] = [query.gateway_id]
    if query.channel_index is not None:
        clauses.append("channel_index = ?")
        params.append(query.channel_index)
    if query.node_num is not None:
        clauses.append("(from_num = ? OR to_num = ?)")
        params.extend([query.node_num, query.node_num])
    if query.direction is not None:
        clauses.append("direction = ?")
        params.append(query.direction)
    if query.since is not None:
        clauses.append("time >= ?")
        params.append(query.since)
    params.append(query.limit)
    rows = conn.execute(
        f"SELECT * FROM messages WHERE {' AND '.join(clauses)} ORDER BY time DESC, id DESC LIMIT ?",
        params,
    ).fetchall()
    return [_message_from_row(row) for row in rows]


def latest_message_id(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT MAX(id) FROM messages").fetchone()
    return int(row[0] or 0)


@dataclass(frozen=True, slots=True)
class ConversationQuery:
    """Messages of one conversation: a channel's broadcasts, or the direct
    messages between the gateway (own_num) and one node (peer_num)."""

    gateway_id: str
    broadcast_num: int
    channel_index: int | None = None
    own_num: int | None = None
    peer_num: int | None = None
    after_id: int = 0
    include_outgoing: bool = False
    limit: int = 50
    newest_first: bool = False


def query_conversation(conn: sqlite3.Connection, query: ConversationQuery) -> list[MessageRecord]:
    clauses = ["gateway_id = ?", "id > ?"]
    params: list[Any] = [query.gateway_id, query.after_id]
    if query.peer_num is None:
        clauses.append("to_num = ? AND channel_index = ?")
        params.extend([query.broadcast_num, query.channel_index])
        if not query.include_outgoing:
            clauses.append("direction = 'in'")
    else:
        incoming = "(direction = 'in' AND from_num = ? AND to_num = ?)"
        params.extend([query.peer_num, query.own_num])
        if query.include_outgoing:
            clauses.append(f"({incoming} OR (direction = 'out' AND to_num = ?))")
            params.append(query.peer_num)
        else:
            clauses.append(incoming)
    order = "DESC" if query.newest_first else "ASC"
    rows = conn.execute(
        f"SELECT * FROM messages WHERE {' AND '.join(clauses)} ORDER BY id {order} LIMIT ?",
        [*params, query.limit],
    ).fetchall()
    return [_message_from_row(row) for row in rows]


def delete_messages_before(conn: sqlite3.Connection, cutoff: int) -> int:
    return conn.execute("DELETE FROM messages WHERE time < ?", (cutoff,)).rowcount


def insert_audit(
    conn: sqlite3.Connection,
    *,
    time: int,
    principal: str | None,
    action: str,
    gateway_id: str | None,
    target: str | None,
    parameters: dict[str, Any] | None,
    outcome: AuditOutcome,
    detail: str | None,
) -> int:
    cursor = conn.execute(
        """
        INSERT INTO audit_log (
            time, principal, action, gateway_id, target, parameters, outcome, detail
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            time,
            principal,
            action,
            gateway_id,
            target,
            json.dumps(parameters, ensure_ascii=False, sort_keys=True) if parameters else None,
            outcome,
            detail,
        ),
    )
    return int(cursor.lastrowid or 0)


def recent_audit(conn: sqlite3.Connection, limit: int = 50) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT * FROM audit_log ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
    return [dict(row) for row in rows]


def _message_from_row(row: sqlite3.Row) -> MessageRecord:
    return MessageRecord(
        id=row["id"],
        gateway_id=row["gateway_id"],
        direction=row["direction"],
        packet_id=row["packet_id"],
        from_num=row["from_num"],
        to_num=row["to_num"],
        channel_index=row["channel_index"],
        text=row["text"],
        time=row["time"],
        rx_snr=row["rx_snr"],
        rx_rssi=row["rx_rssi"],
        hop_start=row["hop_start"],
        hop_limit=row["hop_limit"],
        via_mqtt=bool(row["via_mqtt"]),
        delivery=row["delivery"],
        error_reason=row["error_reason"],
        principal=row["principal"],
    )


def insert_gateway(
    conn: sqlite3.Connection, row: dict[str, Any], *, created_at: int, principal: str | None
) -> None:
    conn.execute(
        """
        INSERT INTO gateways (
            id, transport, host, port, device, read_only, restart, created_at, principal
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            row["id"],
            row["transport"],
            row.get("host"),
            row.get("port"),
            row.get("device"),
            int(bool(row.get("read_only", False))),
            row.get("restart") or "unless-stopped",
            created_at,
            principal,
        ),
    )


def delete_gateway(conn: sqlite3.Connection, gateway_id: str) -> bool:
    return conn.execute("DELETE FROM gateways WHERE id = ?", (gateway_id,)).rowcount > 0


def list_gateways(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """Stored gateways in the shape of the configuration file's gateway entries."""
    rows = conn.execute(
        "SELECT id, transport, host, port, device, read_only, restart FROM gateways "
        "ORDER BY created_at, id"
    ).fetchall()
    result = []
    for row in rows:
        entry: dict[str, Any] = {
            "id": row["id"],
            "transport": row["transport"],
            "read_only": bool(row["read_only"]),
            "restart": row["restart"],
        }
        if row["transport"] == "tcp":
            entry.update(host=row["host"], port=row["port"])
        else:
            entry["device"] = row["device"]
        result.append(entry)
    return result


def insert_gateway_stop(
    conn: sqlite3.Connection, gateway_id: str, *, stopped_at: int, principal: str | None
) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO gateway_stops (gateway_id, stopped_at, principal) VALUES (?, ?, ?)",
        (gateway_id, stopped_at, principal),
    )


def delete_gateway_stop(conn: sqlite3.Connection, gateway_id: str) -> bool:
    return (
        conn.execute("DELETE FROM gateway_stops WHERE gateway_id = ?", (gateway_id,)).rowcount > 0
    )


def list_gateway_stops(conn: sqlite3.Connection) -> dict[str, int]:
    """Gateway ids stopped through MCP, with the time they were stopped."""
    rows = conn.execute("SELECT gateway_id, stopped_at FROM gateway_stops").fetchall()
    return {row["gateway_id"]: int(row["stopped_at"]) for row in rows}


@dataclass(frozen=True, slots=True)
class BackupRecord:
    created_at: int
    gateway_id: str
    node_num: int
    node_id: str
    long_name: str | None
    firmware: str | None
    note: str | None
    principal: str | None
    data: str
    id: int | None = None


def insert_backup(conn: sqlite3.Connection, record: BackupRecord) -> int:
    cursor = conn.execute(
        """
        INSERT INTO config_backups (
            created_at, gateway_id, node_num, node_id, long_name, firmware, note, principal, data
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            record.created_at,
            record.gateway_id,
            record.node_num,
            record.node_id,
            record.long_name,
            record.firmware,
            record.note,
            record.principal,
            record.data,
        ),
    )
    return int(cursor.lastrowid or 0)


def get_backup(conn: sqlite3.Connection, backup_id: int) -> BackupRecord | None:
    row = conn.execute("SELECT * FROM config_backups WHERE id = ?", (backup_id,)).fetchone()
    return _backup_from_row(row) if row is not None else None


def list_backups(
    conn: sqlite3.Connection, *, node_num: int | None = None, limit: int = 50
) -> list[BackupRecord]:
    """Newest first. The data column is left empty; use get_backup for the contents."""
    sql = (
        "SELECT id, created_at, gateway_id, node_num, node_id, long_name, firmware, note, "
        "principal, '' AS data FROM config_backups"
    )
    params: list[Any] = []
    if node_num is not None:
        sql += " WHERE node_num = ?"
        params.append(node_num)
    sql += " ORDER BY created_at DESC, id DESC LIMIT ?"
    params.append(limit)
    return [_backup_from_row(row) for row in conn.execute(sql, params).fetchall()]


def delete_backup(conn: sqlite3.Connection, backup_id: int) -> bool:
    return conn.execute("DELETE FROM config_backups WHERE id = ?", (backup_id,)).rowcount > 0


def _backup_from_row(row: sqlite3.Row) -> BackupRecord:
    return BackupRecord(
        id=row["id"],
        created_at=row["created_at"],
        gateway_id=row["gateway_id"],
        node_num=row["node_num"],
        node_id=row["node_id"],
        long_name=row["long_name"],
        firmware=row["firmware"],
        note=row["note"],
        principal=row["principal"],
        data=row["data"],
    )


@dataclass(frozen=True, slots=True)
class WatchEntry:
    gateway_id: str
    node_num: int
    node_id: str
    label: str | None = None
    created_at: int = 0
    principal: str | None = None
    long_name: str | None = None
    samples: int = 0
    first_sample: int | None = None
    last_sample: int | None = None


def insert_watch_entry(conn: sqlite3.Connection, entry: WatchEntry) -> bool:
    """Add a node to a gateway's watch list; False if it was already on it."""
    cursor = conn.execute(
        """
        INSERT OR IGNORE INTO watch_list (
            gateway_id, node_num, node_id, label, created_at, principal, long_name
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (
            entry.gateway_id,
            entry.node_num,
            entry.node_id,
            entry.label,
            entry.created_at,
            entry.principal,
            entry.long_name,
        ),
    )
    return cursor.rowcount == 1


def delete_watch_entry(conn: sqlite3.Connection, gateway_id: str, node_num: int) -> bool:
    return (
        conn.execute(
            "DELETE FROM watch_list WHERE gateway_id = ? AND node_num = ?",
            (gateway_id, node_num),
        ).rowcount
        > 0
    )


def update_watch_name(
    conn: sqlite3.Connection, gateway_id: str, node_num: int, long_name: str
) -> None:
    conn.execute(
        "UPDATE watch_list SET long_name = ? WHERE gateway_id = ? AND node_num = ?"
        " AND long_name IS NOT ?",
        (long_name, gateway_id, node_num, long_name),
    )


@dataclass(frozen=True, slots=True)
class WatchStats:
    window_samples: int
    window_lora: int
    window_mqtt: int
    battery_time: int | None
    battery_level: int | None
    voltage: float | None
    battery_first: int | None
    battery_last: int | None
    battery_readings: int


def watch_stats(conn: sqlite3.Connection, gateway_id: str, node_num: int, since: int) -> WatchStats:
    """What the stored samples say about one node: path mix and battery."""
    where = "gateway_id = ? AND node_num = ?"
    window = conn.execute(
        f"""
        SELECT COUNT(*) AS n, COALESCE(SUM(via_mqtt = 0), 0) AS lora,
               COALESCE(SUM(via_mqtt = 1), 0) AS mqtt
        FROM node_samples WHERE {where} AND time >= ?
        """,
        (gateway_id, node_num, since),
    ).fetchone()
    battery = f"{where} AND kind = 'telemetry' AND variant = 'device'"
    level = "json_extract(payload, '$.battery_level')"
    latest = conn.execute(
        f"""
        SELECT time, {level} AS level, json_extract(payload, '$.voltage') AS voltage
        FROM node_samples WHERE {battery} AND {level} IS NOT NULL
        ORDER BY time DESC, id DESC LIMIT 1
        """,
        (gateway_id, node_num),
    ).fetchone()

    def end_of_window(order: str) -> int | None:
        # 101 marks external power and says nothing about the battery.
        row = conn.execute(
            f"""
            SELECT {level} AS level FROM node_samples
            WHERE {battery} AND time >= ? AND {level} BETWEEN 0 AND 100
            ORDER BY time {order}, id {order} LIMIT 1
            """,
            (gateway_id, node_num, since),
        ).fetchone()
        return None if row is None else int(row["level"])

    readings = conn.execute(
        f"""
        SELECT COUNT(*) FROM node_samples
        WHERE {battery} AND time >= ? AND {level} BETWEEN 0 AND 100
        """,
        (gateway_id, node_num, since),
    ).fetchone()[0]
    return WatchStats(
        window_samples=int(window["n"]),
        window_lora=int(window["lora"]),
        window_mqtt=int(window["mqtt"]),
        battery_time=None if latest is None else int(latest["time"]),
        battery_level=None if latest is None else int(latest["level"]),
        voltage=None if latest is None or latest["voltage"] is None else float(latest["voltage"]),
        battery_first=end_of_window("ASC"),
        battery_last=end_of_window("DESC"),
        battery_readings=int(readings),
    )


def delete_watch_entries(conn: sqlite3.Connection, gateway_id: str) -> int:
    """Forget a gateway's whole list; its samples are left to expire."""
    return conn.execute("DELETE FROM watch_list WHERE gateway_id = ?", (gateway_id,)).rowcount


def list_watch_entries(
    conn: sqlite3.Connection, *, gateway_id: str | None = None
) -> list[WatchEntry]:
    """Watch list entries with how many samples are stored for each."""
    sql = """
        SELECT w.*, COUNT(s.id) AS samples, MIN(s.time) AS first_sample, MAX(s.time) AS last_sample
        FROM watch_list AS w
        LEFT JOIN node_samples AS s
            ON s.gateway_id = w.gateway_id AND s.node_num = w.node_num
    """
    params: list[Any] = []
    if gateway_id is not None:
        sql += " WHERE w.gateway_id = ?"
        params.append(gateway_id)
    sql += " GROUP BY w.gateway_id, w.node_num ORDER BY w.gateway_id, w.created_at"
    return [
        WatchEntry(
            gateway_id=row["gateway_id"],
            node_num=row["node_num"],
            node_id=row["node_id"],
            label=row["label"],
            created_at=row["created_at"],
            principal=row["principal"],
            long_name=row["long_name"],
            samples=int(row["samples"]),
            first_sample=row["first_sample"],
            last_sample=row["last_sample"],
        )
        for row in conn.execute(sql, params).fetchall()
    ]


def watched_nodes(conn: sqlite3.Connection) -> set[tuple[str, int]]:
    rows = conn.execute("SELECT gateway_id, node_num FROM watch_list").fetchall()
    return {(row["gateway_id"], int(row["node_num"])) for row in rows}


@dataclass(frozen=True, slots=True)
class SampleRecord:
    gateway_id: str
    node_num: int
    time: int
    kind: str
    payload: dict[str, Any]
    variant: str | None = None
    packet_id: int | None = None
    rx_snr: float | None = None
    rx_rssi: int | None = None
    hops: int | None = None
    channel_index: int | None = None
    via_mqtt: bool = False


def insert_sample(conn: sqlite3.Connection, record: SampleRecord) -> bool:
    """Store one received packet; False if this packet is already stored."""
    cursor = conn.execute(
        """
        INSERT OR IGNORE INTO node_samples (
            gateway_id, node_num, time, kind, variant, packet_id,
            rx_snr, rx_rssi, hops, channel_index, via_mqtt, payload
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            record.gateway_id,
            record.node_num,
            record.time,
            record.kind,
            record.variant,
            record.packet_id,
            record.rx_snr,
            record.rx_rssi,
            record.hops,
            record.channel_index,
            int(record.via_mqtt),
            json.dumps(record.payload, ensure_ascii=False, sort_keys=True),
        ),
    )
    return cursor.rowcount == 1


ARRIVAL_BUCKET_SECONDS = 600


def upsert_arrivals(
    conn: sqlite3.Connection, gateway_id: str, rows: list[tuple[int, int, int, int]]
) -> None:
    """Add (node_num, bucket, lora, mqtt) counts to the stored buckets."""
    conn.execute("BEGIN")
    try:
        conn.executemany(
            """
            INSERT INTO arrival_buckets (gateway_id, node_num, bucket, lora, mqtt)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (gateway_id, node_num, bucket) DO UPDATE SET
                lora = lora + excluded.lora, mqtt = mqtt + excluded.mqtt
            """,
            [(gateway_id, num, bucket, lora, mqtt) for num, bucket, lora, mqtt in rows],
        )
        conn.execute("COMMIT")
    except BaseException:
        conn.execute("ROLLBACK")
        raise


def arrival_counts(
    conn: sqlite3.Connection, gateway_id: str, from_bucket: int
) -> tuple[dict[int, tuple[int, int]], int | None]:
    """Counts per node from this bucket on, and the oldest bucket stored for the gateway."""
    rows = conn.execute(
        """
        SELECT node_num, SUM(lora) AS lora, SUM(mqtt) AS mqtt FROM arrival_buckets
        WHERE gateway_id = ? AND bucket >= ? GROUP BY node_num
        """,
        (gateway_id, from_bucket),
    ).fetchall()
    oldest = conn.execute(
        "SELECT MIN(bucket) FROM arrival_buckets WHERE gateway_id = ?", (gateway_id,)
    ).fetchone()[0]
    return {int(r["node_num"]): (int(r["lora"]), int(r["mqtt"])) for r in rows}, oldest


def delete_arrivals_before(conn: sqlite3.Connection, cutoff: int) -> int:
    """Delete only buckets that end by the cutoff.

    A window starts at the bucket holding its start time; dropping the bucket the
    cutoff falls in would leave a window as long as the retention incomplete.
    """
    return conn.execute(
        "DELETE FROM arrival_buckets WHERE bucket + ? <= ?", (ARRIVAL_BUCKET_SECONDS, cutoff)
    ).rowcount


def delete_arrivals_for_gateway(conn: sqlite3.Connection, gateway_id: str) -> None:
    conn.execute("DELETE FROM arrival_buckets WHERE gateway_id = ?", (gateway_id,))


@dataclass(frozen=True, slots=True)
class ProbeRecord:
    gateway_id: str
    node_num: int
    node_id: str
    operation: str
    sent_at: int
    finished_at: int
    outcome: str
    telemetry_type: str | None = None
    job_id: str | None = None
    principal: str | None = None
    error_reason: str | None = None
    waited_seconds: float | None = None
    elapsed_seconds: float | None = None
    hops_towards: int | None = None
    hops_back: int | None = None
    weakest_snr: float | None = None
    result: dict[str, Any] | None = None


_PROBE_COLUMNS = (
    "gateway_id, node_num, node_id, operation, telemetry_type, job_id, principal, sent_at,"
    " finished_at, outcome, error_reason, waited_seconds, elapsed_seconds, hops_towards,"
    " hops_back, weakest_snr, result"
)


def insert_probe(conn: sqlite3.Connection, record: ProbeRecord) -> None:
    conn.execute(
        f"INSERT INTO probes ({_PROBE_COLUMNS}) VALUES ({', '.join('?' * 17)})",
        (
            record.gateway_id,
            record.node_num,
            record.node_id,
            record.operation,
            record.telemetry_type,
            record.job_id,
            record.principal,
            record.sent_at,
            record.finished_at,
            record.outcome,
            record.error_reason,
            record.waited_seconds,
            record.elapsed_seconds,
            record.hops_towards,
            record.hops_back,
            record.weakest_snr,
            None if record.result is None else json.dumps(record.result),
        ),
    )


def job_probes(conn: sqlite3.Connection, job_id: str) -> list[ProbeRecord]:
    rows = conn.execute(
        f"SELECT {_PROBE_COLUMNS} FROM probes WHERE job_id = ? ORDER BY id", (job_id,)
    ).fetchall()
    return [
        ProbeRecord(**{**dict(row), "result": json.loads(row["result"]) if row["result"] else None})
        for row in rows
    ]


@dataclass(frozen=True, slots=True)
class ProbeStats:
    attempts: int
    received: int
    last_at: int | None
    last_outcome: str | None


# Outcomes of requests that reached the mesh; not_sent rows never did.
_ATTEMPTED = "outcome IN ('received', 'failed', 'no_response')"


def probe_stats(
    conn: sqlite3.Connection, gateway_id: str, node_num: int, operation: str, since: int
) -> ProbeStats:
    """Attempts and answers since a time, and the newest attempt of any age."""
    where = f"gateway_id = ? AND node_num = ? AND operation = ? AND {_ATTEMPTED}"
    window = conn.execute(
        f"""
        SELECT COUNT(*) AS n, COALESCE(SUM(outcome = 'received'), 0) AS ok
        FROM probes WHERE {where} AND sent_at >= ?
        """,
        (gateway_id, node_num, operation, since),
    ).fetchone()
    last = conn.execute(
        f"SELECT sent_at, outcome FROM probes WHERE {where} ORDER BY sent_at DESC, id DESC LIMIT 1",
        (gateway_id, node_num, operation),
    ).fetchone()
    return ProbeStats(
        attempts=int(window["n"]),
        received=int(window["ok"]),
        last_at=None if last is None else int(last["sent_at"]),
        last_outcome=None if last is None else str(last["outcome"]),
    )


@dataclass(frozen=True, slots=True)
class ProbeJobRecord:
    id: str
    gateway_id: str
    operation: str
    timeout_seconds: int
    nodes: list[dict[str, Any]]
    state: str
    created_at: int
    telemetry_type: str | None = None
    detail: str | None = None
    principal: str | None = None
    finished_at: int | None = None
    readback: dict[str, Any] | None = None


def insert_probe_job(conn: sqlite3.Connection, job: ProbeJobRecord) -> None:
    conn.execute(
        """
        INSERT INTO probe_jobs (
            id, gateway_id, operation, telemetry_type, timeout_seconds, nodes, state,
            detail, principal, created_at, finished_at, readback
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            job.id,
            job.gateway_id,
            job.operation,
            job.telemetry_type,
            job.timeout_seconds,
            json.dumps(job.nodes),
            job.state,
            job.detail,
            job.principal,
            job.created_at,
            job.finished_at,
            None if job.readback is None else json.dumps(job.readback),
        ),
    )


def finish_probe_job(
    conn: sqlite3.Connection, job_id: str, state: str, finished_at: int, detail: str | None
) -> None:
    conn.execute(
        "UPDATE probe_jobs SET state = ?, finished_at = ?, detail = ? WHERE id = ?",
        (state, finished_at, detail, job_id),
    )


def interrupt_running_probe_jobs(conn: sqlite3.Connection, finished_at: int) -> int:
    return conn.execute(
        "UPDATE probe_jobs SET state = 'interrupted', finished_at = ?,"
        " detail = 'the service stopped while the job was running' WHERE state = 'running'",
        (finished_at,),
    ).rowcount


def get_probe_job(conn: sqlite3.Connection, job_id: str) -> ProbeJobRecord | None:
    row = conn.execute("SELECT * FROM probe_jobs WHERE id = ?", (job_id,)).fetchone()
    return None if row is None else _probe_job_from_row(row)


def list_probe_jobs(
    conn: sqlite3.Connection, *, gateway_id: str | None = None, limit: int = 10
) -> list[ProbeJobRecord]:
    sql = "SELECT * FROM probe_jobs"
    params: list[Any] = []
    if gateway_id is not None:
        sql += " WHERE gateway_id = ?"
        params.append(gateway_id)
    sql += " ORDER BY created_at DESC, rowid DESC LIMIT ?"
    params.append(limit)
    return [_probe_job_from_row(row) for row in conn.execute(sql, params).fetchall()]


def _probe_job_from_row(row: sqlite3.Row) -> ProbeJobRecord:
    return ProbeJobRecord(
        id=row["id"],
        gateway_id=row["gateway_id"],
        operation=row["operation"],
        telemetry_type=row["telemetry_type"],
        timeout_seconds=int(row["timeout_seconds"]),
        nodes=json.loads(row["nodes"]),
        state=row["state"],
        detail=row["detail"],
        principal=row["principal"],
        created_at=int(row["created_at"]),
        finished_at=row["finished_at"],
        readback=json.loads(row["readback"]) if row["readback"] else None,
    )


def delete_probes_before(conn: sqlite3.Connection, cutoff: int) -> int:
    """Old attempts, and finished jobs created before the cutoff."""
    conn.execute("DELETE FROM probe_jobs WHERE created_at < ? AND state != 'running'", (cutoff,))
    return conn.execute("DELETE FROM probes WHERE sent_at < ?", (cutoff,)).rowcount


def delete_samples_before(conn: sqlite3.Connection, cutoff: int) -> int:
    return conn.execute("DELETE FROM node_samples WHERE time < ?", (cutoff,)).rowcount


@dataclass(frozen=True, slots=True)
class SampleQuery:
    gateway_id: str
    node_num: int
    kind: str | None = None
    variant: str | None = None
    since: int | None = None
    until: int | None = None
    limit: int = 200
    newest_first: bool = True


def _sample_filter(query: SampleQuery) -> tuple[str, list[Any]]:
    clauses = ["gateway_id = ?", "node_num = ?"]
    params: list[Any] = [query.gateway_id, query.node_num]
    for column, value in (
        ("kind", query.kind),
        ("variant", query.variant),
    ):
        if value is not None:
            clauses.append(f"{column} = ?")
            params.append(value)
    if query.since is not None:
        clauses.append("time >= ?")
        params.append(query.since)
    if query.until is not None:
        clauses.append("time <= ?")
        params.append(query.until)
    return " AND ".join(clauses), params


def query_samples(conn: sqlite3.Connection, query: SampleQuery) -> list[SampleRecord]:
    where, params = _sample_filter(query)
    order = "DESC" if query.newest_first else "ASC"
    rows = conn.execute(
        f"SELECT * FROM node_samples WHERE {where} ORDER BY time {order}, id {order} LIMIT ?",
        [*params, query.limit],
    ).fetchall()
    return [
        SampleRecord(
            gateway_id=row["gateway_id"],
            node_num=row["node_num"],
            time=row["time"],
            kind=row["kind"],
            variant=row["variant"],
            packet_id=row["packet_id"],
            rx_snr=row["rx_snr"],
            rx_rssi=row["rx_rssi"],
            hops=row["hops"],
            channel_index=row["channel_index"],
            via_mqtt=bool(row["via_mqtt"]),
            payload=json.loads(row["payload"]),
        )
        for row in rows
    ]


def count_samples(conn: sqlite3.Connection, query: SampleQuery) -> int:
    where, params = _sample_filter(query)
    row = conn.execute(f"SELECT COUNT(*) FROM node_samples WHERE {where}", params).fetchone()
    return int(row[0])


@dataclass(frozen=True, slots=True)
class WebhookEndpoint:
    principal: str
    url: str
    secret: str
    created_at: int
    updated_at: int
    last_attempt_at: int | None = None
    last_success_at: int | None = None
    last_status: int | None = None
    last_error: str | None = None
    consecutive_failures: int = 0
    authorization: str | None = None


def upsert_webhook_endpoint(
    conn: sqlite3.Connection,
    principal: str,
    url: str,
    secret: str,
    *,
    at: int,
    authorization: str | None = None,
) -> bool:
    """Store a token's endpoint; True when it replaced an existing one.

    Replacing keeps the subscriptions and starts the delivery record afresh.
    """
    existed = (
        conn.execute("SELECT 1 FROM webhook_endpoints WHERE principal = ?", (principal,)).fetchone()
        is not None
    )
    conn.execute(
        """
        INSERT INTO webhook_endpoints
            (principal, url, secret, authorization, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (principal) DO UPDATE SET
            url = excluded.url,
            secret = excluded.secret,
            authorization = excluded.authorization,
            updated_at = excluded.updated_at,
            last_attempt_at = NULL,
            last_success_at = NULL,
            last_status = NULL,
            last_error = NULL,
            consecutive_failures = 0
        """,
        (principal, url, secret, authorization, at, at),
    )
    return existed


def delete_webhook_endpoint(conn: sqlite3.Connection, principal: str) -> int | None:
    """Remove a token's endpoint and its subscriptions; None if it had no endpoint."""
    row = conn.execute(
        "SELECT COUNT(*) FROM webhook_subscriptions WHERE principal = ?", (principal,)
    ).fetchone()
    deleted = conn.execute(
        "DELETE FROM webhook_endpoints WHERE principal = ?", (principal,)
    ).rowcount
    return int(row[0]) if deleted else None


def list_webhook_endpoints(conn: sqlite3.Connection) -> list[WebhookEndpoint]:
    rows = conn.execute("SELECT * FROM webhook_endpoints ORDER BY principal").fetchall()
    return [WebhookEndpoint(**dict(row)) for row in rows]


def get_webhook_endpoint(conn: sqlite3.Connection, principal: str) -> WebhookEndpoint | None:
    row = conn.execute(
        "SELECT * FROM webhook_endpoints WHERE principal = ?", (principal,)
    ).fetchone()
    return WebhookEndpoint(**dict(row)) if row else None


def record_webhook_result(
    conn: sqlite3.Connection,
    principal: str,
    url: str,
    *,
    at: int,
    ok: bool,
    status: int | None,
    error: str | None,
) -> None:
    """Note the outcome of one notification, unless the endpoint changed meanwhile."""
    if ok:
        conn.execute(
            """
            UPDATE webhook_endpoints SET last_attempt_at = ?, last_success_at = ?,
                last_status = ?, last_error = NULL, consecutive_failures = 0
            WHERE principal = ? AND url = ?
            """,
            (at, at, status, principal, url),
        )
    else:
        conn.execute(
            """
            UPDATE webhook_endpoints SET last_attempt_at = ?, last_status = ?,
                last_error = ?, consecutive_failures = consecutive_failures + 1
            WHERE principal = ? AND url = ?
            """,
            (at, status, error, principal, url),
        )


type SubscriptionKind = Literal["channel", "direct"]


@dataclass(frozen=True, slots=True)
class WebhookSubscription:
    id: int
    principal: str
    gateway_id: str
    kind: SubscriptionKind
    channel_index: int | None
    from_num: int | None
    created_at: int


def insert_webhook_subscription(
    conn: sqlite3.Connection,
    principal: str,
    gateway_id: str,
    kind: SubscriptionKind,
    channel_index: int | None,
    from_num: int | None,
    *,
    at: int,
) -> tuple[WebhookSubscription, bool]:
    """Add a subscription; returns it and whether it is new rather than already present."""
    cursor = conn.execute(
        """
        INSERT OR IGNORE INTO webhook_subscriptions
            (principal, gateway_id, kind, channel_index, from_num, created_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (principal, gateway_id, kind, channel_index, from_num, at),
    )
    row = conn.execute(
        """
        SELECT * FROM webhook_subscriptions
        WHERE principal = ? AND gateway_id = ? AND kind = ?
            AND channel_index IS ? AND from_num IS ?
        """,
        (principal, gateway_id, kind, channel_index, from_num),
    ).fetchone()
    return WebhookSubscription(**dict(row)), cursor.rowcount == 1


def delete_webhook_subscription(
    conn: sqlite3.Connection, principal: str, subscription_id: int
) -> WebhookSubscription | None:
    row = conn.execute(
        "SELECT * FROM webhook_subscriptions WHERE id = ? AND principal = ?",
        (subscription_id, principal),
    ).fetchone()
    if row is None:
        return None
    conn.execute("DELETE FROM webhook_subscriptions WHERE id = ?", (subscription_id,))
    return WebhookSubscription(**dict(row))


def delete_gateway_subscriptions(conn: sqlite3.Connection, gateway_id: str) -> int:
    return conn.execute(
        "DELETE FROM webhook_subscriptions WHERE gateway_id = ?", (gateway_id,)
    ).rowcount


def list_webhook_subscriptions(
    conn: sqlite3.Connection, principal: str | None = None
) -> list[WebhookSubscription]:
    sql = "SELECT * FROM webhook_subscriptions"
    params: list[Any] = []
    if principal is not None:
        sql += " WHERE principal = ?"
        params.append(principal)
    rows = conn.execute(sql + " ORDER BY id", params).fetchall()
    return [WebhookSubscription(**dict(row)) for row in rows]


def count_webhook_subscriptions(conn: sqlite3.Connection, principal: str) -> int:
    row = conn.execute(
        "SELECT COUNT(*) FROM webhook_subscriptions WHERE principal = ?", (principal,)
    ).fetchone()
    return int(row[0])


@dataclass(frozen=True, slots=True)
class WebhookFailure:
    principal: str
    time: int
    event: str
    delivery_id: str
    host: str
    attempts: int
    gateway_id: str | None = None
    message_id: int | None = None
    status: int | None = None
    error: str | None = None
    id: int | None = None


def insert_webhook_failure(conn: sqlite3.Connection, failure: WebhookFailure) -> None:
    conn.execute(
        """
        INSERT INTO webhook_failures (
            principal, time, event, delivery_id, gateway_id, message_id,
            host, attempts, status, error
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            failure.principal,
            failure.time,
            failure.event,
            failure.delivery_id,
            failure.gateway_id,
            failure.message_id,
            failure.host,
            failure.attempts,
            failure.status,
            failure.error,
        ),
    )


def list_webhook_failures(
    conn: sqlite3.Connection, principal: str, *, since: int, limit: int
) -> list[WebhookFailure]:
    rows = conn.execute(
        """
        SELECT * FROM webhook_failures WHERE principal = ? AND time >= ?
        ORDER BY time DESC, id DESC LIMIT ?
        """,
        (principal, since, limit),
    ).fetchall()
    return [WebhookFailure(**dict(row)) for row in rows]


def delete_webhook_failures_before(conn: sqlite3.Connection, cutoff: int) -> int:
    return conn.execute("DELETE FROM webhook_failures WHERE time < ?", (cutoff,)).rowcount


type RemoteTrust = Literal["trusted", "not_trusted", "unknown"]
type FavoriteSource = Literal["direct", "service", "auto_admin"]
type FavoriteState = Literal["confirmed", "accepted", "unconfirmed", "inferred"]


@dataclass(frozen=True, slots=True)
class RemoteNodeRecord:
    gateway_num: int
    gateway_key: str
    node_num: int
    node_id: str
    long_name: str | None = None
    trust: RemoteTrust = "unknown"
    firmware: str | None = None
    hw_model: str | None = None
    role: str | None = None
    last_probe_at: int | None = None
    last_success_at: int | None = None
    last_error: str | None = None
    last_error_at: int | None = None


def upsert_remote_node(conn: sqlite3.Connection, record: RemoteNodeRecord) -> None:
    conn.execute(
        """
        INSERT INTO remote_nodes (
            gateway_num, gateway_key, node_num, node_id, long_name, trust, firmware,
            hw_model, role, last_probe_at, last_success_at, last_error, last_error_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (gateway_num, gateway_key, node_num) DO UPDATE SET
            node_id = excluded.node_id,
            long_name = excluded.long_name,
            trust = excluded.trust,
            firmware = excluded.firmware,
            hw_model = excluded.hw_model,
            role = excluded.role,
            last_probe_at = excluded.last_probe_at,
            last_success_at = excluded.last_success_at,
            last_error = excluded.last_error,
            last_error_at = excluded.last_error_at
        """,
        (
            record.gateway_num,
            record.gateway_key,
            record.node_num,
            record.node_id,
            record.long_name,
            record.trust,
            record.firmware,
            record.hw_model,
            record.role,
            record.last_probe_at,
            record.last_success_at,
            record.last_error,
            record.last_error_at,
        ),
    )


def get_remote_node(
    conn: sqlite3.Connection, gateway_num: int, gateway_key: str, node_num: int
) -> RemoteNodeRecord | None:
    row = conn.execute(
        "SELECT * FROM remote_nodes WHERE gateway_num = ? AND gateway_key = ? AND node_num = ?",
        (gateway_num, gateway_key, node_num),
    ).fetchone()
    return _remote_node_from_row(row) if row is not None else None


def list_remote_nodes(
    conn: sqlite3.Connection, gateway_num: int, gateway_key: str
) -> list[RemoteNodeRecord]:
    rows = conn.execute(
        """
        SELECT * FROM remote_nodes WHERE gateway_num = ? AND gateway_key = ?
        ORDER BY IFNULL(last_success_at, 0) DESC, node_num
        """,
        (gateway_num, gateway_key),
    ).fetchall()
    return [_remote_node_from_row(row) for row in rows]


def count_remote_nodes_of_other_keys(
    conn: sqlite3.Connection, gateway_num: int, gateway_key: str
) -> int:
    row = conn.execute(
        "SELECT COUNT(*) FROM remote_nodes WHERE gateway_num = ? AND gateway_key != ?",
        (gateway_num, gateway_key),
    ).fetchone()
    return int(row[0])


def _remote_node_from_row(row: sqlite3.Row) -> RemoteNodeRecord:
    return RemoteNodeRecord(
        gateway_num=row["gateway_num"],
        gateway_key=row["gateway_key"],
        node_num=row["node_num"],
        node_id=row["node_id"],
        long_name=row["long_name"],
        trust=row["trust"],
        firmware=row["firmware"],
        hw_model=row["hw_model"],
        role=row["role"],
        last_probe_at=row["last_probe_at"],
        last_success_at=row["last_success_at"],
        last_error=row["last_error"],
        last_error_at=row["last_error_at"],
    )


@dataclass(frozen=True, slots=True)
class RemoteFavorite:
    node_num: int
    favorite_num: int
    is_favorite: bool
    source: FavoriteSource
    state: FavoriteState
    updated_at: int
    gateway_id: str | None = None
    principal: str | None = None


def upsert_remote_favorite(conn: sqlite3.Connection, favorite: RemoteFavorite) -> None:
    conn.execute(
        """
        INSERT INTO remote_favorites (
            node_num, favorite_num, is_favorite, source, state, updated_at, gateway_id, principal
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (node_num, favorite_num) DO UPDATE SET
            is_favorite = excluded.is_favorite,
            source = excluded.source,
            state = excluded.state,
            updated_at = excluded.updated_at,
            gateway_id = excluded.gateway_id,
            principal = excluded.principal
        """,
        (
            favorite.node_num,
            favorite.favorite_num,
            int(favorite.is_favorite),
            favorite.source,
            favorite.state,
            favorite.updated_at,
            favorite.gateway_id,
            favorite.principal,
        ),
    )


def get_remote_favorite(
    conn: sqlite3.Connection, node_num: int, favorite_num: int
) -> RemoteFavorite | None:
    row = conn.execute(
        "SELECT * FROM remote_favorites WHERE node_num = ? AND favorite_num = ?",
        (node_num, favorite_num),
    ).fetchone()
    return _remote_favorite_from_row(row) if row is not None else None


def delete_remote_favorite(conn: sqlite3.Connection, node_num: int, favorite_num: int) -> bool:
    return (
        conn.execute(
            "DELETE FROM remote_favorites WHERE node_num = ? AND favorite_num = ?",
            (node_num, favorite_num),
        ).rowcount
        > 0
    )


def list_remote_favorites(conn: sqlite3.Connection, node_num: int) -> list[RemoteFavorite]:
    rows = conn.execute(
        "SELECT * FROM remote_favorites WHERE node_num = ? ORDER BY updated_at, favorite_num",
        (node_num,),
    ).fetchall()
    return [_remote_favorite_from_row(row) for row in rows]


def replace_direct_favorites(
    conn: sqlite3.Connection,
    node_num: int,
    favorite_nums: list[int],
    *,
    taken_at: int,
    gateway_id: str,
) -> None:
    """Make a node's own NodeDB the whole shadow list, replacing every earlier entry."""
    with conn:
        conn.execute("BEGIN")
        conn.execute("DELETE FROM remote_favorites WHERE node_num = ?", (node_num,))
        conn.executemany(
            """
            INSERT INTO remote_favorites (
                node_num, favorite_num, is_favorite, source, state, updated_at, gateway_id
            ) VALUES (?, ?, 1, 'direct', 'confirmed', ?, ?)
            """,
            [(node_num, num, taken_at, gateway_id) for num in favorite_nums],
        )
        conn.execute(
            """
            INSERT INTO remote_favorite_snapshots (node_num, taken_at, gateway_id)
            VALUES (?, ?, ?)
            ON CONFLICT (node_num) DO UPDATE SET
                taken_at = excluded.taken_at, gateway_id = excluded.gateway_id
            """,
            (node_num, taken_at, gateway_id),
        )


def get_favorite_snapshot(conn: sqlite3.Connection, node_num: int) -> tuple[int, str] | None:
    row = conn.execute(
        "SELECT taken_at, gateway_id FROM remote_favorite_snapshots WHERE node_num = ?",
        (node_num,),
    ).fetchone()
    return (int(row["taken_at"]), row["gateway_id"]) if row is not None else None


def _remote_favorite_from_row(row: sqlite3.Row) -> RemoteFavorite:
    return RemoteFavorite(
        node_num=row["node_num"],
        favorite_num=row["favorite_num"],
        is_favorite=bool(row["is_favorite"]),
        source=row["source"],
        state=row["state"],
        updated_at=row["updated_at"],
        gateway_id=row["gateway_id"],
        principal=row["principal"],
    )
