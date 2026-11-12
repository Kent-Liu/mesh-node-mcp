# Error codes

[繁體中文](errors.zh-TW.md)

Tools report expected failures as MCP tool errors with a stable code, a
message and, in most cases, a suggested next step. This page lists every code
so that agents and scripts can react to a failure without parsing the wording.

## How an error arrives

A failed call returns a result with `isError: true`, a single text block and
no `structuredContent`:

```text
Error executing tool node_get_info: gateway_not_found: no gateway with id 'home' Hint: Call gateway_list to see the available gateway ids.
```

The text has four parts: the prefix `Error executing tool <tool>: ` added by
the MCP SDK, the code, the message, and an optional ` Hint: ` followed by the
suggested next step. A script can take the code with:

```python
import re

match = re.match(r"Error executing tool \S+: ([a-z_]+): ", text)
code = match.group(1) if match else None
```

The codes are stable: they are not renamed and keep their meaning. Messages
and hints are written for people and agents and may change; do not match on
them. New codes may be added, so treat an unknown code like any other failure.

Two kinds of errors carry no code:

- Arguments that do not match the tool's input schema (a missing `gateway`, a
  string where a number belongs) are rejected by the SDK before the tool runs.
  The text continues with `N validation error(s) for <tool>Arguments` and the
  offending fields. Fix the arguments rather than retrying.
- An unexpected failure inside the service shows only the exception text after
  the prefix. It is logged on the service; report it to the operator.

## What is not an error

- A dangerous write first returns a normal result with `status:
  "confirmation_required"`, a preview and a code. Nothing has changed yet; see
  [How confirmation works](../README.md#how-confirmation-works).
- Results that describe the mesh report outcomes in fields, not as errors: a
  traceroute without an answer, a probe job item with `outcome: "no_response"`,
  or a remote command whose reply never came are successful calls.
- When a probe job (`probe_start`) cannot send to one node, the job goes on
  and that item gets `outcome: "not_sent"` with the code from the table below
  in `error_reason`, for example `rate_limited` or `gateway_not_connected`.
  A cancelled item has `error_reason: "cancelled"`.

## Codes

Retry says whether calling again with the same arguments can succeed without
anything else changing first.

### Arguments and lookups

| Code | Meaning | What to do | Retry |
| --- | --- | --- | --- |
| `invalid_argument` | An argument passed the schema but its value is not acceptable: an unknown config field, a value out of range, a malformed node id, a text over the byte limit, incompatible options. | Correct the argument as the message says. | No |
| `node_not_found` | No node in the gateway's NodeDB matches the given id or name. Nodes appear only after the gateway has heard them. | Search with `node_list`; wait for the node to be heard. | Later |
| `node_ambiguous` | A name matches several nodes; the message lists their ids. | Pass the node id instead of the name. | No |
| `channel_not_found` | The channel index is not in use. | `channel_list` shows the channels. | No |
| `job_not_found` | No probe job with that id. | `probe_status` without `job_id` lists recent jobs. | No |
| `chat_not_found` | No open chat with that id. Chats end when the service restarts. | `chat_list` shows open chats; start a new one with `chat_start`. | No |
| `subscription_not_found` | This token has no webhook subscription with that id. | `webhook_status` lists the token's subscriptions. | No |

### Gateways and connections

| Code | Meaning | What to do | Retry |
| --- | --- | --- | --- |
| `gateway_not_found` | No gateway with that id. | `gateway_list` shows the ids. | No |
| `gateway_not_connected` | The gateway is connecting, waiting to reconnect, or stopped. The message gives the state and the last connection error. | When stopped, `gateway_start`; otherwise wait for the automatic reconnect (`gateway_list` shows `next_retry_at`). | Later |
| `gateway_timeout` | The node did not answer a request in time, or the connection worker did not respond while the connection is re-established. | Retry after a few seconds; the node may be restarting. | Yes |
| `gateway_conflict` | `gateway_add` uses an id or an address that an existing gateway already has. | Choose another id; `gateway_list` shows the existing ones. | No |
| `gateway_not_removable` | The gateway is defined in the configuration file, so `gateway_remove` cannot delete it. | The operator edits the configuration and restarts the service. | No |
| `read_only` | The gateway is read-only: set so by the operator, or its firmware is too old or unknown. Writes and transmissions are refused. | Use query tools only; for firmware reasons, upgrade the node. | No |
| `device_in_use` | The serial port belongs to a configured gateway. | Use `node_get_info` on that gateway. | No |
| `device_unavailable` | The serial port could not be opened: wrong path, used by another program, or not passed into the container. | Check the path with `discovery_serial_ports`. | Later |

### Writes to the gateway's own node

| Code | Meaning | What to do | Retry |
| --- | --- | --- | --- |
| `confirmation_invalid` | The confirmation code is unknown or was already used. Any mismatch also spends a code. | Call the tool again without `confirmation_code` for a new preview. | No |
| `confirmation_expired` | The confirmation code is older than `safety.confirmation_ttl_seconds` (120 by default). | Get a new preview. | No |
| `confirmation_mismatch` | The code was issued for another token, tool, gateway, arguments or diff. | Get a new preview with the arguments you mean to apply. | No |
| `node_rejected` | The node refused an admin command, for example `NOT_AUTHORIZED` (managed mode) or `BAD_REQUEST` (values invalid for this hardware or firmware). The message names the reason and says when earlier commands of the same request were already accepted. Remote nodes report it too. | Check the values and the firmware version; for managed mode, change the node on site. | No |
| `no_free_channel` | All eight channel slots are in use, or an import does not fit. | Delete an unused secondary channel, or import with mode `replace`. | No |
| `unsupported` | The hardware cannot do what was asked, for example power itself off. | Use `device_reboot` or remove power. | No |

### Transmitting on the mesh

| Code | Meaning | What to do | Retry |
| --- | --- | --- | --- |
| `rate_limited` | The gateway has used its transmission budget (`safety.mesh_rate_limit`). The hint gives the seconds to wait. | Wait that long. | Later |
| `job_running` | `probe_start` was called while another probe job is queued or running on that gateway. The message names the job, so this also guards against starting the same job twice. | Follow it with `probe_status`, or stop it with `probe_cancel`. | Later |

Waits for the firmware's own limits on traceroute (30 s) and telemetry (10 s)
are not errors: the tools wait and report `waited_seconds`.

### Remote administration

| Code | Meaning | What to do | Retry |
| --- | --- | --- | --- |
| `remote_admin_unavailable` | The gateway cannot send PKI encrypted admin messages: it has no key pair, or licensed (ham) mode has turned encryption off. | See `remote_admin_key_info`. | No |
| `remote_key_unknown` | One of the two has no public key for the other: the gateway cannot encrypt the command for the node, or the node cannot decrypt it (PKI_UNKNOWN_PUBKEY). | Retry once the missing key has been learned from a NodeInfo: the node's broadcast, or the one the gateway sends the node after such a refusal. | Later |
| `remote_key_mismatch` | The remote node received the command but could not decrypt it (NO_CHANNEL): it and the gateway disagree on a public key. Neither replaces a key it already holds for the other. | Remove the gateway from the node's node list (on site or in the app), or the node from the gateway's, so the current key is learned again. | No |
| `remote_not_trusted` | The remote node does not accept admin commands from this gateway. | Add the gateway's public key (`remote_admin_key_info`) to the node's `security.admin_key` on site, then call `remote_node_probe`. | No |
| `remote_unreachable` | The command did not reach the remote node, for example no route or the retries ran out. | `traceroute` shows whether a route exists; retry later. | Later |
| `remote_no_response` | The remote node did not answer a query within the wait. An answer within five minutes is still recorded and shows in `remote_node_list`. | Check `remote_node_list` later, or retry. | Later |
| `remote_firmware_unsupported` | The remote node's firmware is older than 2.7.15 or unknown, so only queries are allowed. | Update the firmware on site. | No |
| `remote_section_missing` | The remote node answered without the requested config section, usually because its firmware was built without that module. | Check the section name; nothing can be written to a module the firmware lacks. | No |
| `remote_lockout` | The new `security.admin_key` list would not hold this gateway's public key, so the node would stop accepting its commands. | Keep the gateway's key (`remote_admin_key_info`) in the list. | No |
| `leaves_gateway_radio` | The LoRa change would move the node to radio settings this gateway does not use, after which the gateway cannot reach it. | Only when the whole mesh moves: change the farthest nodes first and pass `leave_gateway_radio: true`. | No |

### Webhooks and chat

| Code | Meaning | What to do | Retry |
| --- | --- | --- | --- |
| `unauthenticated` | Webhooks belong to the bearer token that registers them, and the request has none (for example over stdio). | Connect over HTTP with a token. | No |
| `webhook_not_registered` | The token has no webhook endpoint, so it cannot subscribe or push a chat. | Call `webhook_set` first, or use chat delivery `auto` or `poll`. | No |
| `webhook_unreachable` | The endpoint's host could not be resolved, or the test `ping` did not get a 2xx answer. The endpoint was not changed. | Check that the receiver runs and accepts the request; pass its token in `authorization` if it answers 401 or 403. | Later |
| `webhook_target_refused` | The endpoint resolves to an address that is not public, such as a private, loopback or multicast address. | Use an endpoint reachable on the public internet. | No |
| `too_many_subscriptions` | The token already has the maximum number of subscriptions. | Remove some with `webhook_unsubscribe`. | No |
| `too_many_chats` | The token already has the maximum number of open chats. | End one with `chat_stop`; `chat_list` shows them. | No |
| `chat_ended` | The chat has ended; the message gives the reason. | Start a new chat with `chat_start`. | No |
