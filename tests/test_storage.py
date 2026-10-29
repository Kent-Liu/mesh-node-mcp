import sqlite3
from pathlib import Path

import anyio
import pytest

from mesh_node_mcp.storage.database import IN_MEMORY, Database, DatabaseError, schema_version
from mesh_node_mcp.storage.migrations import MIGRATIONS
from mesh_node_mcp.storage.repositories import (
    MessageQuery,
    MessageRecord,
    delete_messages_before,
    insert_audit,
    insert_message,
    list_gateways,
    query_messages,
    recent_audit,
    update_delivery,
    watched_nodes,
)


def opened() -> Database:
    database = Database(IN_MEMORY)
    database.open()
    return database


def message(**overrides: object) -> MessageRecord:
    values: dict[str, object] = {
        "gateway_id": "gw",
        "direction": "in",
        "packet_id": 1,
        "from_num": 0xA001,
        "to_num": 0xFFFFFFFF,
        "channel_index": 0,
        "text": "hello",
        "time": 1000,
    }
    values.update(overrides)
    return MessageRecord(**values)  # type: ignore[arg-type]


def test_migrations_create_schema(tmp_path: Path) -> None:
    path = tmp_path / "nested" / "db.sqlite"
    database = Database(path)
    database.open()
    try:
        version = database.run_sync(schema_version)
    finally:
        database.close()
    assert version == len(MIGRATIONS)
    # Reopening an up-to-date database applies nothing and keeps data.
    database = Database(path)
    database.open()
    database.close()


def test_newer_schema_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "db.sqlite"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE schema_version (version INTEGER NOT NULL)")
    conn.execute("INSERT INTO schema_version VALUES (?)", (len(MIGRATIONS) + 1,))
    conn.commit()
    conn.close()
    with pytest.raises(DatabaseError, match="newer than this release"):
        Database(path).open()


def test_run_requires_open() -> None:
    with pytest.raises(DatabaseError):
        Database(IN_MEMORY).run_sync(lambda conn: None)


def test_incoming_duplicates_are_ignored_but_outgoing_are_not() -> None:
    database = opened()
    first = database.run_sync(lambda c: insert_message(c, message()))
    again = database.run_sync(lambda c: insert_message(c, message(text="replayed")))
    other_gateway = database.run_sync(lambda c: insert_message(c, message(gateway_id="gw2")))
    out1 = database.run_sync(lambda c: insert_message(c, message(direction="out")))
    out2 = database.run_sync(lambda c: insert_message(c, message(direction="out")))
    assert first is not None and other_gateway is not None
    assert again is None
    assert out1 is not None and out2 is not None and out1 != out2


def test_query_filters_and_order() -> None:
    database = opened()
    rows = [
        message(packet_id=1, time=100, channel_index=0),
        message(packet_id=2, time=300, channel_index=1),
        message(packet_id=3, time=200, from_num=0xB002, to_num=0xA1B2C3D4),
        message(packet_id=None, time=400, direction="out", from_num=0xA1B2C3D4, to_num=0xB002),
    ]
    for row in rows:
        database.run_sync(lambda c, r=row: insert_message(c, r))

    def ids(query: MessageQuery) -> list[int | None]:
        return [r.packet_id for r in database.run_sync(lambda c: query_messages(c, query))]

    assert ids(MessageQuery("gw")) == [None, 2, 3, 1]
    assert ids(MessageQuery("gw", channel_index=1)) == [2]
    assert ids(MessageQuery("gw", node_num=0xB002)) == [None, 3]
    assert ids(MessageQuery("gw", direction="in", since=150)) == [2, 3]
    assert ids(MessageQuery("gw", limit=1)) == [None]
    assert ids(MessageQuery("other")) == []


def test_update_delivery_and_retention() -> None:
    database = opened()
    message_id = database.run_sync(
        lambda c: insert_message(c, message(direction="out", delivery="sent"))
    )
    assert message_id is not None
    database.run_sync(lambda c: update_delivery(c, message_id, "failed", "MAX_RETRANSMIT"))
    stored = database.run_sync(lambda c: query_messages(c, MessageQuery("gw")))[0]
    assert (stored.delivery, stored.error_reason) == ("failed", "MAX_RETRANSMIT")
    assert database.run_sync(lambda c: delete_messages_before(c, 1001)) == 1


def test_audit_roundtrip() -> None:
    database = opened()
    database.run_sync(
        lambda c: insert_audit(
            c,
            time=5,
            principal="desktop",
            action="message_send",
            gateway_id="gw",
            target="broadcast",
            parameters={"text_bytes": 12, "channel_index": 0},
            outcome="success",
            detail="packet 1 relayed",
        )
    )
    entry = database.run_sync(recent_audit)[0]
    assert entry["principal"] == "desktop"
    assert entry["parameters"] == '{"channel_index": 0, "text_bytes": 12}'


def test_async_run_uses_worker_thread() -> None:
    database = opened()

    async def scenario() -> int:
        return await database.run(lambda c: c.execute("SELECT 41 + 1").fetchone()[0])

    assert anyio.run(scenario) == 42


def test_an_older_database_keeps_its_rows_when_upgraded(tmp_path: Path) -> None:
    """A deployment upgrades in place, so migrations run against existing data."""
    path = tmp_path / "db.sqlite"
    conn = sqlite3.connect(path, isolation_level=None)
    for version, script in enumerate(MIGRATIONS[:3], start=1):
        conn.executescript(
            "CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL);\n"
            f"BEGIN;\n{script}\nINSERT INTO schema_version (version) VALUES ({version});\nCOMMIT;"
        )
    conn.execute(
        "INSERT INTO gateways (id, transport, host, port, read_only, created_at) "
        "VALUES ('old-gw', 'tcp', '192.0.2.10', 4403, 0, 1)"
    )
    conn.close()

    database = Database(path)
    database.open()
    try:
        assert database.run_sync(schema_version) == len(MIGRATIONS)
        stored = database.run_sync(list_gateways)
        # The gateway predates the restart policy and takes the default.
        assert stored == [
            {
                "id": "old-gw",
                "transport": "tcp",
                "read_only": False,
                "restart": "unless-stopped",
                "host": "192.0.2.10",
                "port": 4403,
            }
        ]
        assert database.run_sync(watched_nodes) == set()
    finally:
        database.close()
