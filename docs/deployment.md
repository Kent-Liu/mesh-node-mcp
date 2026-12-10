# Deployment

[繁體中文](deployment.zh-TW.md)

This guide covers what the [README](../README.md) quick start leaves out:
choosing a connection, USB serial on each platform, exposing the service, and
troubleshooting.

## Choosing TCP or USB serial

TCP (port 4403 over Wi-Fi or Ethernet) is the recommended connection. It works
the same on every platform and needs no device passthrough.

A node serves only one TCP client at a time. When another client connects, the
node closes the existing connection. The phone app connected over Wi-Fi, the
`meshtastic` CLI with `--host`, or a second copy of this service will therefore
keep knocking each other off. Give the gateway node's TCP API to this service
alone; phones can still use Bluetooth, and USB serial is not affected.

Nodes with Wi-Fi power saving enabled sometimes drop the first request after
waking up. The service resends such requests once, so this normally shows up
only as a slower reply.

USB serial suits nodes without Wi-Fi (for example nRF52 boards). Use the
stable `/dev/serial/by-id/...` path instead of `/dev/ttyUSB0` or
`/dev/ttyACM0`, whose numbers can change after a replug or reboot.

## Platforms

### Linux

Docker Engine works for both TCP and USB serial.

For a fixed USB device, uncomment `devices` in
[compose/compose.yaml](../compose/compose.yaml) and use the same path in
`config.yaml`:

```yaml
    devices:
      - /dev/serial/by-id/usb-Silicon_Labs_CP2102_USB_to_UART_Bridge_Controller_0001-if00-port0
```

The container user belongs to the `dialout` group (GID 20). If the device on
the host belongs to another group, add its numeric GID:

```sh
stat -c '%g' /dev/serial/by-id/usb-...   # prints the group ID
```

```yaml
    group_add:
      - "986"
```

To let `discovery_serial_ports` see devices plugged in after the container
started, add the override file, which mounts `/dev` and allows USB serial
devices only:

```sh
docker compose -f compose/compose.yaml -f compose/compose.serial-detect.yaml --env-file .env up -d
```

### macOS

Docker Desktop cannot pass USB devices into containers, so use TCP, or use
[OrbStack](https://docs.orbstack.dev/features/usb), which forwards USB serial
adapters into its Linux environment. With OrbStack, attach the device
(`orb usb list`, `orb usb attach <id>`) and pass it in with `devices` as on
Linux.

On recent macOS versions, a container may get "connection refused" or time out
when connecting to a node on the local network even though the Mac itself
reaches it. Allow Docker in System Settings → Privacy & Security → Local
Network, then restart Docker.

### Windows

Use TCP with Docker Desktop. For USB serial, attach the device to WSL 2 with
[usbipd-win](https://github.com/dorssel/usbipd-win) and run Docker Engine
inside that WSL distribution, then follow the Linux instructions.

## Exposing the service

The service speaks plain HTTP on port 8080 and authenticates every request with
a bearer token.

- Keep it on a trusted network. For access from elsewhere, use a VPN such as
  Tailscale or a reverse proxy that terminates TLS; do not forward port 8080
  from the internet.
- To listen on one host address only, change the port mapping, for example
  `"127.0.0.1:8080:8080"` when a reverse proxy runs on the same host.
- Give each agent or person its own token so the audit log shows who did what:

  ```yaml
  auth:
    tokens:
      - name: desktop-agent
        value_env: MESH_NODE_MCP_TOKEN
      - name: automation
        value_env: MESH_NODE_MCP_TOKEN_AUTOMATION
  ```

  Add each variable to `.env` and to `environment` in the compose file. To
  revoke a token, remove it and restart the container.

## Limiting what agents can do

| Setting | Effect |
|---|---|
| `safety.read_only: true` | Only read tools are registered |
| `gateways[].read_only: true` | Writes to that gateway are refused |
| `safety.disabled_tools` | Listed tools are not registered |
| `safety.mesh_rate_limit` | Limits messages, telemetry requests and traceroutes per gateway |
| `safety.expose_channel_keys` | Registers `channel_url_export`, which returns channel keys; leave it off unless you need it |
| `safety.confirmation_ttl_seconds` | Lifetime of confirmation codes for dangerous operations |

Run `check-config` after editing; unknown tool names in `disabled_tools` are
reported as errors.

Every tool's schema is sent to the agent's model on each request, and the write
and dangerous tools account for most of that text. On a deployment that only
needs to watch a mesh, listing them in `disabled_tools` both removes them from
the agent's choices and leaves far less for the model to read on every request.

## Sharing a node with other clients

A node serves one TCP client at a time: a phone app on Wi-Fi and this service
take the connection from each other in turn. `gateway_stop` closes the
connection and keeps it closed, so the node is free until `gateway_start`. It
works for gateways from the configuration file as well, because it changes no
configuration, and the stop is remembered across restarts of the service.

`gateways[].restart` decides what happens after an unplanned drop:

| Value | Behaviour |
|---|---|
| `unless-stopped` (default) | Reconnect with a backoff; stay down after `gateway_stop` |
| `no` | Connect once at startup; stay down after any drop until `gateway_start` |

Use `no` for a node you mostly use from a phone and only occasionally through
an agent. `gateway_list` reports `stopped_since` and `stopped_reason`, which
tells a gap in the message history from a node that went quiet.

## Administering remote nodes

The `remote_*` tools manage nodes the gateway reaches over LoRa. A remote node
accepts them only when the gateway's public key is in its `security.admin_key`
list, and adding it has to happen on site or over a direct connection:

1. Call `remote_admin_key_info` for the gateway's public key.
2. Connect to the remote node directly and add the key, with the official CLI
   (`meshtastic --set security.admin_key base64:<key>`) or in the app's
   security settings. A node holds up to three admin keys.
3. Call `remote_node_probe`. `trusted` means the node accepts the gateway; the
   result also shows its firmware, and writes need 2.7.15 or later.

Both nodes must have heard each other's NodeInfo before this works: the
gateway encrypts with the remote node's public key, and the remote node needs
the gateway's key to decrypt. A remote node missing it drops the packet
without an answer, which shows up as `no_response`.

Each request travels over the mesh and back. Over several hops an answer often
takes 30 seconds or more, so the tools wait up to
`remote_admin.reply_timeout_seconds` (90 by default) for each request. Set the
MCP client's tool timeout above that plus the command wait below. The service
resends only the reads that prepare a write, once; otherwise the firmware
retries on its own, and an answer arriving within
five minutes of a timeout is still recorded in `remote_node_list` and the
shadow list.

A remote node never acknowledges a command it carried out, such as a favorite
change; the firmware only answers refusals. So `remote_node_set_favorite`,
`remote_node_remove`, `remote_node_add` and `remote_node_set_time` wait `remote_admin.command_wait_seconds` (30 by default) for a refusal and
then report the command as sent, with `remote_acknowledged` false and, for
favorites, the shadow entry `unconfirmed`. That is the normal result. When the remote node is
a direct neighbour of the gateway, the gateway may also report
`MAX_RETRANSMIT`, because nothing acknowledged the packet; the command may
still have been carried out, and the result says so. A command can take two
requests, since the session passkey is fetched first.

Remote configuration writes (`remote_config_set`, the owner, position, channel,
key and reboot tools) read the current values first, because the firmware
replaces a whole section with each write, and read them back afterwards. One
call can therefore take a read, a passkey request, the command wait and a
read-back. A read before a write that gets no answer is sent once more, as
packets are often lost over several hops, so the longest call is about 390
seconds at the defaults; set the MCP client's tool timeout above that. When the change restarts the node, the call returns after
the command and a background read-back job follows; `probe_status` shows it.
`remote_channel_list` reads the channels one request each, up to the first
unused slot, and waits out the rate limit between them, so it takes longer
still. `remote_channel_add` reuses a channel list read in the last 10 minutes
and then only re-reads the slot it writes, so list the channels first.
`remote_channel_delete` moves the later channels down one slot, as the
Meshtastic app does, which takes one write and one read-back per moved channel.

Remote changes that cannot be undone over the mesh are refused: an admin key
list without the gateway's key, ignoring the gateway, deleting the primary
channel and setting keys through `remote_config_set`. LoRa settings that would
take the node off the gateway's radio channel are refused unless the call says
`leave_gateway_radio: true`; when the whole mesh changes settings, change the
farthest nodes first and the gateway last.

- Once a remote node accepts the gateway's key, the firmware marks the gateway
  as a favorite on that node, except in the `CLIENT_BASE` role.
- Remote nodes cannot be asked for their favorites. `remote_favorite_list`
  shows a shadow list: the node's own NodeDB from a time it was connected
  directly to this service, plus changes made through
  `remote_node_set_favorite`, `remote_node_remove` and `remote_node_add`.
  Changes made in the phone app do not show up.
- Changing the gateway's key pair ends remote administration on every node
  that holds the old key, and `remote_node_list` starts over for the new key.
- To keep agents away from remote administration, list the twenty-two
  `remote_*` tools in `safety.disabled_tools`.

## Watching nodes over time

Query tools report a node's current state only. `watch_add` puts a node on a
gateway's watch list, and from then on everything it sends is stored, so
`watch_history` can show how, say, its battery developed over weeks. Samples
are kept for `storage.watch_retention_days` (90 by default).

Each watched node writes roughly 150 rows a day when it reports position every
15 minutes and telemetry every 30, which is a few megabytes over 90 days; a
node that sends something every minute is closer to 30 MB. Keeping the list to
the nodes you actually follow is the lever that matters; shortening the
retention bounds the file size but does not reduce how much is written.

A gateway's own node is the expensive entry. Its device telemetry has been seen
arriving every minute, about 1600 rows a day, so watching it costs around ten
times a neighbour that only broadcasts periodically. The interval follows the
node's own telemetry settings, so measure it rather than assume. Watch the
gateway node when you want that trend recorded, not by default.

Row counts understate what reaches the disk. Each sample is committed on its
own, and SQLite writes whole pages for the table and for each of its indexes,
so a 200-byte row costs tens of kilobytes of writes and one node at a sample
per minute amounts to tens of megabytes a day. That is immaterial for disk
space, but worth knowing on a device that boots from an SD card.

## Message notifications

Instead of polling `message_list`, a client can register a webhook endpoint
with `webhook_set` and subscribe it with `webhook_subscribe` to a channel, or
to the direct messages a gateway receives. Each received message that matches
is posted to the endpoint with its contents; messages sent through the service
are not. A token has one endpoint, sees only its own subscriptions, and
several tokens can subscribe to the same channel.

- The URL must be https, and its host must resolve to public addresses only:
  private ranges, loopback, link-local and the CGNAT range Tailscale uses are
  refused, and redirects are not followed. `webhooks.allow_private_targets`
  lifts the address check for local development; https stays required, so the
  receiver then needs a certificate the container trusts.
- `webhook_set` first sends a `ping` event and saves nothing unless the
  endpoint answers it with a 2xx status.
- Receivers that authenticate with a token rather than the signature, such as
  the webhook triggers of automation services, answer that `ping` with 401 or
  403. Pass the whole header value, for example `Bearer <token>`, as
  `authorization` to `webhook_set`; it is sent as the `Authorization` header
  with every request, stored like the secret and never returned by a tool.
- Every request carries `X-Mesh-Node-Event`, `X-Mesh-Node-Delivery` (unchanged
  across retries, for deduplication) and `X-Mesh-Node-Signature:
  t=<unix seconds>,v1=<hex>`, where `v1` is the HMAC-SHA256 of
  `<t>.<raw body>` keyed with the secret. Check it on the raw body before
  parsing the JSON, and reject old timestamps:

  ```python
  import hashlib
  import hmac
  import time


  def verify(secret: str, header: str, body: bytes, tolerance: int = 300) -> bool:
      fields = dict(part.split("=", 1) for part in header.split(","))
      timestamp = int(fields["t"])
      expected = hmac.new(
          secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256
      ).hexdigest()
      fresh = abs(time.time() - timestamp) <= tolerance
      return fresh and hmac.compare_digest(expected, fields["v1"])
  ```

- A notification is attempted up to four times over about six minutes, retrying
  only after a connection error, a timeout, 429 or 5xx. Notifications may
  arrive out of order; sort by the message `id`. What is given up on is listed
  by `webhook_failures` for `storage.webhook_failure_retention_days` (7 by
  default), and pending notifications are lost if the service restarts. Each
  carries the message id, so a client can fetch what it missed with
  `message_list`.
- A failing endpoint is never disabled; `webhook_status` flags it with the
  last error and the number of failures in a row.
- Removing a token from the configuration stops deliveries to its endpoint.

## Chat mode

`chat_start` opens a chat with a channel or, by direct message, with one node.
The agent then relays the user's text with `chat_send`, which splits text over
150 bytes into up to five messages numbered like "(1/3) ", so the receiver can
tell when one is missing, and shows the user what comes back. Each
part is sent once the previous one was heard relayed or acknowledged (at most
10 seconds) and at least 8 seconds after it: a LoRa radio cannot listen while
it transmits, so a part sent right behind another is easily lost while
neighbours relay the first one or send something of their own, such as a bot
answering it. Over several hops an acknowledgement can take tens of seconds;
one arriving within 5 minutes of sending still updates the message's delivery
in `message_list`. A chat
ends with `chat_stop`, after 30 minutes without a message in either direction,
or when the service restarts.

Replies reach the agent in one of two ways:

- Without a webhook endpoint the agent calls `chat_wait`, which returns as soon
  as a message arrives or a sent message fails, or after `timeout_seconds` (60
  by default, at most 300). Successful delivery results wait for the next
  return rather than ending the wait.
  The MCP client's own tool call timeout must be longer than that. Every call
  is a turn of the agent's model, so a longer wait costs fewer tokens, but what
  the user types while the call is waiting is only relayed after it returns.
- With an endpoint registered for the token, replies are posted to it instead,
  with the chat id in `chat_ids`, and the agent does not poll. The service only
  delivers the request; turning it into a new turn of the agent is up to the
  client. A reply the endpoint did not accept is still returned by the next
  `chat_send` or `chat_wait`.

## Data and backups

The `mesh-node-mcp-data` volume holds the SQLite database: received and sent
messages (kept for `storage.message_retention_days`), samples of watched nodes
(kept for `storage.watch_retention_days`), per-node packet counts by path
(`storage.arrival_retention_days`, 7 by default), every traceroute and telemetry
request with its result (`storage.probe_retention_days`, 90 by default), the audit log, gateways added with
`gateway_add`, webhook endpoints with their signing secrets, and node backups
taken with `config_backup`. Node backups contain the nodes' secrets (private key, Wi-Fi password, channel and
MQTT keys), so treat the volume and any copy of it as sensitive, and remove
backups you no longer need with `config_backup_delete`. Back the volume up with
the service stopped:

```sh
docker compose -f compose/compose.yaml --env-file .env stop
docker run --rm -v mesh-node-mcp_mesh-node-mcp-data:/data -v "$PWD":/backup \
  busybox tar czf /backup/mesh-node-mcp-data.tgz -C /data .
docker compose -f compose/compose.yaml --env-file .env start
```

Take a node backup with `config_backup` before firmware updates and larger
changes. After a firmware update resets settings or the key pair,
`config_restore` shows what differs and writes it back; `parts` can limit it,
for example to `config.security` for the key pair only.

## Health and logs

The container health check reports whether the service itself is running. A
disconnected gateway does not make the container unhealthy, so a node being
offline does not cause restarts; use `gateway_list` or the logs to see
connection state. Set `logging.format: json` for log collectors and
`logging.level: DEBUG` when investigating a problem.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| Gateway stays `connecting` or `disconnected`, but the node answers from the host | macOS Local Network permission (see above), or a firewall between the container network and the node |
| Gateway reconnects every few seconds or minutes | Another TCP client (phone app, CLI, second service) is using the same node; `gateway_stop` hands the node over for as long as you need it |
| Gateway stays `stopped` | Someone called `gateway_stop`, or the connection dropped and `restart` is `no`; `gateway_start` connects again |
| `watch_history` returns nothing | The node was put on the list after the period asked about, or is not on it at all; nothing is stored retroactively |
| `webhook_set` returns `webhook_target_refused` | The host resolves to a private, loopback, link-local or CGNAT (Tailscale) address; endpoints must be reachable on the public internet |
| `webhook_set` returns `webhook_unreachable` | The endpoint did not answer the `ping` with 2xx: the receiver is not running, rejects the signature, or its certificate is not trusted |
| `webhook_set` returns `webhook_unreachable` with HTTP 401 or 403 | The receiver wants a token; pass it as `authorization`, for example `Bearer <token>` |
| Notifications stopped arriving | `webhook_status` shows the last error; `webhook_failures` lists what was missed, with message ids for `message_list` |
| `chat_wait` fails with a client timeout | The client's tool call timeout is shorter than `timeout_seconds` |
| `Permission denied` opening a serial device | Device group differs from `dialout`; add its GID with `group_add` |
| Board restarts when probed | Opening the port toggled DTR/RTS on some USB bridges; probe only the port you mean |
| `discovery_serial_ports` shows nothing | The device is not passed into the container; use `devices` or the serial-detect override (Linux) |
| Writes return `read_only` | Firmware older than 2.7.15, unknown firmware, or read-only set in the configuration; `gateway_list` shows the reason |
| `confirmation_mismatch` | Arguments changed or the node's current value changed since the preview; call again without a code for a new preview |

## Licenses in the image

The image contains `/licenses/LICENSE` (MIT, this project),
`/licenses/GPL-3.0.txt`, `/licenses/THIRD_PARTY_LICENSES` and each package's
license texts under `/licenses/packages`. The `meshtastic` version is pinned in
`uv.lock`; `THIRD_PARTY_LICENSES` links to the matching source tag. See the
license section of the README for what this means for redistribution.
