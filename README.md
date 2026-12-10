# mesh-node-mcp

[繁體中文](README.zh-TW.md)

An MCP (Model Context Protocol) server for managing Meshtastic nodes. It keeps
long-lived connections to one or more nodes over TCP or USB serial and lets any
MCP-capable AI agent query them, send messages, change settings and find new
nodes, with safety checks in between.

It uses the official `meshtastic` Python package directly instead of wrapping
the CLI, and ships as a container image for amd64 and arm64.

- Several directly connected nodes ("gateways") in one service, each with its
  own command queue and automatic reconnect
- Read tools answer from the state the node already sent, without transmitting
- A watch list keeps what chosen nodes report, for trends over weeks
- Webhooks post received channel or direct messages to an agent as they
  arrive, and chat mode relays a conversation between the user and a channel
  or node
- A gateway's connection can be stopped, handing the node's single TCP slot
  back without stopping the service
- Remote nodes that trust the gateway's admin key can be checked, read one
  config section at a time and have their favorites changed over the mesh
- Writes show a "current → new" diff; dangerous changes need a one-time
  confirmation code
- Read-only mode, per-tool disabling, mesh rate limiting and an audit log
- Streamable HTTP transport with bearer tokens

Requires node firmware 2.7.15 or later. Older nodes connect in read-only mode.

## Quick start

You need Docker with Compose, and a node reachable over TCP (Wi-Fi or Ethernet,
port 4403) or plugged in over USB on a Linux host.

```sh
git clone https://github.com/Kent-Liu/mesh-node-mcp.git
cd mesh-node-mcp

cp config/config.example.yaml config/config.yaml
# Edit config/config.yaml: under `gateways`, set `host` of `home-gw` to your
# node's IP address and delete `desk-gw` (or the other way round for a USB node).

echo "MESH_NODE_MCP_TOKEN=$(openssl rand -hex 32)" > .env
docker compose -f compose/compose.yaml --env-file .env up -d
docker compose -f compose/compose.yaml --env-file .env logs -f
```

Every `docker compose` command needs `--env-file .env`; without it Compose
stops with "required variable MESH_NODE_MCP_TOKEN is missing a value".

The MCP endpoint is `http://<host>:8080/mcp`, where `<host>` is the machine
running Docker and `/mcp` is `server.path` in `config.yaml`. The token for the
client is the value in `.env` (`cat .env`).

Check the configuration without starting the service:

```sh
docker compose -f compose/compose.yaml --env-file .env run --rm mesh-node-mcp check-config
```

Upgrade:

```sh
docker compose -f compose/compose.yaml --env-file .env pull
docker compose -f compose/compose.yaml --env-file .env up -d
```

If pulling the image fails, for example because no release has been published
yet, build it locally under the same name and run `up -d` again:

```sh
docker build -t ghcr.io/kent-liu/mesh-node-mcp:latest .
```

Configuration is mounted from `config/`, and the database (messages, audit
log, gateways added at runtime) lives in the `mesh-node-mcp-data` volume, so
upgrades keep both.

See [docs/deployment.md](docs/deployment.md) for USB serial on each platform,
network exposure and troubleshooting.

## Connecting an MCP client

Point the client at the endpoint with the Streamable HTTP transport and send
the token as a bearer token. The exact configuration format depends on the
client; a common form is:

```json
{
  "mcpServers": {
    "mesh-node": {
      "type": "http",
      "url": "http://192.168.1.20:8080/mcp",
      "headers": { "Authorization": "Bearer <token from .env>" }
    }
  }
}
```

Some tools wait for answers over the mesh: `chat_wait` up to 300 seconds and a
`remote_*` write up to about 390 seconds at the defaults. Raise the client's
tool call timeout accordingly, or it gives up while the service is still
waiting; [docs/deployment.md](docs/deployment.md) explains the timings.

The service speaks plain HTTP. When the agent runs on another machine, put it
behind a VPN such as Tailscale or a reverse proxy with TLS rather than exposing
port 8080 to the internet.

## Tools

Risk levels: `read` never changes anything; `write` changes a node or
transmits on the mesh and is refused on read-only gateways; `dangerous` can
take a node off the mesh or lose data and additionally needs a confirmation
code. Some tools are dangerous only for certain fields; their result states the
risk of that call.

| Tool | Risk | Purpose |
|---|---|---|
| `gateway_list` | read | Gateways, connection state, firmware, read-only reasons |
| `gateway_add` | write | Add a gateway at runtime (kept across restarts) |
| `gateway_remove` | write | Remove a gateway added at runtime |
| `gateway_stop` | write | Close a gateway's connection and keep it closed, freeing the node |
| `gateway_start` | write | Connect to a stopped gateway again |
| `node_get_info` | read | Owner, hardware, firmware, role, battery, channel utilization |
| `node_list` | read | Nodes in the NodeDB with SNR, hops, last heard, battery and power source; compact rows by default, counts of nodes heard over radio, MQTT or both in a time window |
| `telemetry_get` | read | Latest telemetry the gateway has received |
| `telemetry_request` | write | Ask a node for fresh telemetry, including health sensors and pax counts |
| `traceroute` | write | Trace the route to a node |
| `nodeinfo_request` | write | Exchange user info with a node and check its public key against the stored one |
| `position_request` | write | Ask a node for its position, without sending the gateway's coordinates |
| `neighborinfo_request` | write | Ask a node which nodes it hears directly, with SNR |
| `probe_start` | write | Traceroute or request telemetry from several nodes in a background job |
| `probe_status` | read | Progress and per-node results of probe jobs |
| `probe_cancel` | write | Stop a running probe job |
| `message_send` | write | Send a text message to a channel or a node, with ACK tracking |
| `message_list` | read | Messages received and sent |
| `watch_add` | write | Keep what a node sends, for trend queries |
| `watch_remove` | write | Stop keeping a node's packets |
| `watch_list` | read | Watched nodes with a health summary: in the NodeDB or not, last heard, battery and power source, packets by path, battery change and traceroute success over a window |
| `watch_history` | read | A watched node's history as a field trend or as raw samples |
| `webhook_set` | write | Register this token's https endpoint, signing secret and optional Authorization header |
| `webhook_remove` | write | Remove this token's endpoint and its subscriptions |
| `webhook_subscribe` | write | Have a channel's or the direct messages' new messages posted to the endpoint |
| `webhook_unsubscribe` | write | Remove a subscription |
| `webhook_status` | read | This token's endpoint, subscriptions and delivery health |
| `webhook_failures` | read | Notifications to this token's endpoint that were given up on |
| `chat_start` | read | Start relaying a conversation with a channel or a node |
| `chat_send` | write | Send the user's text in a chat, split when longer than one message |
| `chat_wait` | read | Wait for replies in a chat |
| `chat_stop` | read | End a chat |
| `chat_list` | read | This token's open and recently ended chats |
| `channel_list` | read | Channels, with key type instead of key |
| `channel_add` | write | Add a channel |
| `channel_set` | dangerous | Change a channel |
| `channel_delete` | dangerous | Delete a channel |
| `channel_url_import` | dangerous | Apply a channel URL |
| `channel_url_export` | read | Channel URL including keys; only when `safety.expose_channel_keys` is on |
| `config_get` | read | Read config and module config sections |
| `config_export` | read | Export the node configuration as YAML |
| `config_set` | dangerous | Change config fields (LoRa, device, position, power, network, ...) |
| `node_set_owner` | write | Set long and short name; the node restarts |
| `position_set_fixed` | write | Set a fixed position |
| `position_clear_fixed` | write | Clear the fixed position |
| `node_set_favorite` | write | Mark or unmark a favorite node |
| `node_set_ignored` | write | Ignore or unignore a node |
| `node_remove` | write | Delete one node from the NodeDB (not the gateway itself) |
| `node_add` | dangerous | Add or update a node in the NodeDB, from fields or a contact link; replacing a stored public key needs confirmation |
| `security_regenerate_keys` | dangerous | Have the node generate a new key pair |
| `security_set_keys` | dangerous | Put a known key pair back, for example after a firmware update reset it |
| `config_backup` | read | Back up a node's full configuration, keys and channels into the service |
| `config_backup_list` | read | List stored backups |
| `config_backup_delete` | write | Delete a stored backup |
| `config_restore` | dangerous | Write a backup back to the same node, only what differs |
| `device_reboot` | dangerous | Reboot the node |
| `device_shutdown` | dangerous | Power off the node |
| `device_factory_reset` | dangerous | Factory reset the node |
| `device_nodedb_reset` | dangerous | Clear the node database |
| `node_set_time` | write | Set the node's clock to the service's time |
| `node_connection_status` | read | The node's Wi-Fi, Ethernet, Bluetooth and serial link status |
| `remote_admin_key_info` | read | The gateway's public key and how to make a remote node trust it |
| `remote_node_probe` | write | Check over the mesh whether a remote node accepts the gateway, and its firmware |
| `remote_node_list` | read | Remote nodes probed or administered, trust state, last answer and error |
| `remote_config_get` | write | Read one config section from a remote node |
| `remote_node_set_favorite` | write | Mark or unmark a favorite on a remote node |
| `remote_node_remove` | write | Delete a node from a remote node's NodeDB |
| `remote_node_add` | write | Add or update a node in a remote node's NodeDB |
| `remote_node_set_time` | write | Set a remote node's clock to the service's time |
| `remote_node_connection_status` | write | A remote node's Wi-Fi, Ethernet, Bluetooth and serial link status |
| `remote_favorite_list` | read | A remote node's favorites as recorded by the service (shadow list) |
| `remote_config_set` | dangerous | Change a remote node's config or module config section; radio, power, role and admin changes need confirmation |
| `remote_node_get_owner` | write | Read a remote node's owner names and flags |
| `remote_node_set_owner` | write | Set a remote node's owner names |
| `remote_position_set_fixed` | write | Give a remote node a fixed position |
| `remote_position_clear_fixed` | write | Remove a remote node's fixed position |
| `remote_node_set_ignored` | write | Ignore or stop ignoring a node on a remote node |
| `remote_channel_list` | write | List a remote node's channels, one request per channel |
| `remote_channel_add` | write | Add a secondary channel on a remote node |
| `remote_channel_set` | dangerous | Change a remote node's channel; name or key changes need confirmation |
| `remote_channel_delete` | dangerous | Delete a remote node's secondary channel, leaving later channels in place |
| `remote_security_regenerate_keys` | dangerous | Have a remote node generate a new key pair; the gateway then learns the new key |
| `remote_device_reboot` | dangerous | Restart a remote node and check that it comes back |
| `discovery_serial_ports` | read | List serial ports and mark likely Meshtastic devices |
| `discovery_serial_probe` | write | Identify the node on a serial port |
| `discovery_network_scan` | write | Scan a private IPv4 range for nodes on TCP 4403 |

Discovery only reports what it finds; add a node with `gateway_add`. Probing a
serial port can reset some ESP32 boards, and identifying a node over TCP
disconnects its current TCP client, so both count as writes.

## How confirmation works

1. The agent calls a dangerous tool, for example `config_set` changing
   `lora.region`.
2. The service returns `confirmation_required` with the diff and a
   confirmation code valid for 120 seconds.
3. The agent shows the diff to you and, once you agree, calls the same tool
   again with the same arguments and the code.

The code is bound to the token, the tool, the gateway, the arguments and the
previewed diff, and works once. Every write, including refused and failed
ones, is recorded in the audit log with the token name as the operator.

## Errors

A failed call returns `isError: true` with a stable error code, a message and
usually a hint, for example `gateway_not_connected: ... Hint: ...`.
[docs/errors.md](docs/errors.md) lists every code and what to do about it.

## Configuration

[config/config.example.yaml](config/config.example.yaml) lists every option
with its default. The main sections:

| Section | Purpose |
|---|---|
| `server` | Listen address, port and endpoint path |
| `auth.tokens` | Named tokens; each names the environment variable holding its value |
| `gateways` | Nodes connected at startup (`tcp` with `host`/`port`, or `serial` with `device`), optionally `read_only` and `restart` |
| `safety` | Global `read_only`, `disabled_tools`, confirmation lifetime, mesh rate limit, `expose_channel_keys` |
| `discovery` | Largest scan range (default /22), concurrency and timeout |
| `webhooks` | `allow_private_targets`, for local development only |
| `remote_admin` | How long the `remote_*` tools wait for each answer (90 seconds by default) and for a refusal of a command (30 seconds by default) |
| `storage` | Database path and how long messages, watch list samples and webhook failures are kept |
| `logging` | Level and `text` or `json` output |

Gateways listed in the file cannot be removed through MCP, but they can be
stopped and started, which changes no configuration. `restart` decides what
happens after an unplanned drop: `unless-stopped` (the default) reconnects with
a backoff, `no` leaves the gateway down until `gateway_start`. A stop made
through MCP also survives a restart of the service. Tools named in
`disabled_tools`, and every non-read tool when `safety.read_only` is on, are not
registered at all, so agents never see them.

## Development

Requires Python 3.13 and [uv](https://docs.astral.sh/uv/).

```sh
uv sync
uv run ruff check
uv run ruff format --check
uv run pyright
uv run pytest
```

Tests against a real node are skipped unless a TCP node is given:

```sh
MESH_NODE_MCP_TEST_TCP_HOST=192.168.1.10 uv run pytest tests/integration
```

Design documents (Traditional Chinese): [requirements](docs/requirements.md)
and [architecture](docs/architecture.md).

Do not copy code from the `meshtastic` package, the `meshtastic/protobufs`
repository or other GPL projects into this repository; see the license section
below. Use the installed package through imports instead.

When runtime dependencies change, regenerate the third-party license list:

```sh
docker build --target third-party-licenses --output type=local,dest=. .
```

## License

This project's own source code is licensed under the [MIT License](LICENSE).

At runtime the service imports the [`meshtastic`](https://github.com/meshtastic/python)
Python package, which is licensed under GPL-3.0-only. This includes the
protobuf code generated from `meshtastic/protobufs` that ships inside the
package.

Together they form a combined work that is distributed under GPL-3.0-only.
The container images published by this project are such combined works and
carry the license label `MIT AND GPL-3.0-only`. Each image contains the GPL
text, this project's license and the licenses of all bundled packages under
`/licenses`. The `meshtastic` version is pinned in `uv.lock`, and
[THIRD_PARTY_LICENSES](THIRD_PARTY_LICENSES) links to its source code.

What this means in practice:

- Running the service yourself, at home or inside an organization, creates no
  additional obligations. You do not have to publish anything, including
  changes you only use yourself.
- If you distribute it, modified or not, including publishing your own
  container image, you must comply with GPL-3.0: make the corresponding source
  code available under GPL-3.0 and keep the license notices.
- The files written for this project remain available under MIT on their own,
  for example when you reuse parts of them in software that does not use
  `meshtastic`.

This is a summary, not legal advice; the license texts are authoritative.

## Trademark

Meshtastic® is a registered trademark of Meshtastic LLC. This project is not
affiliated with or endorsed by Meshtastic LLC.
