# edgelink-nodes-modbus

Modbus TCP client nodes for EdgeLinkd, compatible with the TCP subset of
[`node-red-contrib-modbus`](https://github.com/BiancoRoyal/node-red-contrib-modbus) v5.
The protocol is implemented in Rust (MBAP framing plus FC1/2/3/4/5/6/15/16 PDUs), so the
plug-in needs neither Node.js nor `modbus-serial`.

This crate is deliberately separate from the regular EdgeLinkd build: it is **not enabled by
default**. Add the crate to a binary (or enable the app feature), and link it so its node
types register:

```toml
edgelink-nodes-modbus = "5"
```

```rust
use edgelink_nodes_modbus as _; // register the node types
```

With this repository's `edgelinkd` binary:

```console
cargo build --features nodes_modbus
```

A build without the feature contains no Modbus node types and no Modbus palette entries.

## Nodes

| Node type | Kind | Inputs / outputs | Behaviour |
|---|---|---|---|
| `modbus-client` | config node | – | One shared Modbus TCP connection; requests are serialized |
| `modbus-getter` | flow node | 1 / 2 | FC1/FC2/FC3/FC4 read on every input message |
| `modbus-write` | flow node | 1 / 2 | FC5/FC6/FC15/FC16 write on every input message |
| `modbus-response` | flow node | 1 / 0 | Shows the received read/write result as node status |

Flow JSON uses the upstream `"type"` strings, so existing `node-red-contrib-modbus` flows
bind to these nodes unchanged.

### `modbus-client`

| Property | Default | Meaning |
|---|---|---|
| `clienttype` | `tcp` | Only `tcp` is supported |
| `tcpHost` / `tcpPort` | `127.0.0.1` / `502` | Modbus TCP endpoint |
| `tcpType` | `DEFAULT` | Only plain Modbus TCP; `MODBUS-RTU`/`MODBUS-ASCII` are rejected |
| `unit_id` | `1` (empty → `0` for TCP) | Default unit id for the client's nodes |
| `clientTimeout` | `1000` ms | Connect and request timeout |
| `reconnectTimeout` | `2000` ms | Minimum delay between reconnect attempts |
| `reconnectOnTimeout` | `true` | Drop the socket after a request timeout, forcing a fresh connect; when `false` the socket is kept and a late answer is discarded by transaction id |
| `commandDelay` | `1` ms | Delay after a completed request |
| `bufferCommands` | `true` | Requests are serialized; `false` is rejected |

The connection is opened lazily on the first request and re-opened on the next request after
a transport error (or after `reconnectTimeout` when it failed). A connection or timeout
error is reported to the flow's node, it is never silently retried forever. Answers are
matched to requests by transaction id: a late answer to a request that already timed out is
discarded, and a timeout in the middle of an answer does not desynchronise the connection.

### `modbus-getter`

| Property | Default | Meaning |
|---|---|---|
| `server` | – | `modbus-client` id |
| `dataType` | – | `Coil` (FC1), `Input` (FC2), `HoldingRegister` (FC3), `InputRegister` (FC4) |
| `adr` / `quantity` | – | Start address (0..65535) and register/bit count |
| `unitid` | client default | Per-node unit id override |
| `keepMsgProperties` | `false` | Keep the input message's other properties on output 1 |
| `emptyMsgOnFail` | `false` | Send `payload: ""` plus `msg.error` to both outputs when the request fails |
| `delayOnStart` / `startDelayTime` | `false` / `10` s | Ignore input for the first N seconds |
| `showStatusActivities` | `false` | Report `waiting…`, `reading`, `reading done`, `timeout`/`error` statuses |
| `showErrors` | `false` | Report a failed request to `catch` nodes |
| `enableDeformedMessages`, `useIOFile` | `false` | Rejected with `NotSupported` |

Output 1 (the "message") carries the read values:

```jsonc
{
  "topic": "<input topic or node id>",
  "messageId": "<24 hex>",
  "payload": [100, 200, 300],
  "modbusRequest": { "value": "go", "unitid": 1, "fc": 3, "address": "0", "quantity": "3", "messageId": "..." },
  "responseBuffer": { "data": [100, 200, 300], "buffer": <Buffer>, "fc": 3 }
}
```

Output 2 (the "raw response") has `payload` set to the `responseBuffer` object, the values
in `values`, and no `responseBuffer` key — exactly like upstream.

### `modbus-write`

| Property | Default | Meaning |
|---|---|---|
| `server` | – | `modbus-client` id |
| `dataType` | – | `Coil` (FC5), `HoldingRegister` (FC6), `MCoils` (FC15), `MHoldingRegisters` (FC16) |
| `adr` / `quantity` | – | Start address and element count (multi-writes require `quantity == payload length`) |
| `unitid` | client default | Per-node unit id override |
| `keepMsgProperties`, `emptyMsgOnFail`, `delayOnStart`, `startDelayTime` | as above | as above |
| `showStatusActivities`, `showErrors` | `false` | as above |

`msg.payload` is the value (or an object with `value`): the coil state for FC5, a register
number for FC6 (a fraction is truncated, like `parseInt`), an array for FC15/FC16. Output 1
carries the command payload, output 2 the raw response; a quantity mismatch fails the request
without touching the wire.

The FC5 coil is **off** only for `0`, `"0"`, `false` and `null`, exactly as upstream; every
other value switches it **on**. The strings `"true"`/`"false"` (and comma-separated JSON
arrays) are converted only when they arrive in `msg.payload.value`, the shape HTTP-fed flows
use. A bare `msg.payload = "false"` is therefore a non-empty string and switches the coil
**on** — send `false`, `0` or `{ "value": "false" }` instead.

Writes to unit id `0` (the default when `unit_id` is empty) wait for an answer like any other
write: many Modbus TCP devices answer unit id 0, and their exception responses are reported.
Only when no answer arrives within `clientTimeout` does the node fabricate the echo response
(unit id 0 is the broadcast address), as upstream does; the connection is kept in that case.

### `modbus-response`

Consumes read/write results and shows them as node status: a payload object whose `data` is
longer than `registerShowMax` (default 20) shows `active got length: N`, otherwise the payload
is shown as text. There are no outputs.

## Example

```json
[
  { "id": "f1", "type": "tab", "label": "modbus" },
  { "id": "c1", "type": "modbus-client", "name": "PLC",
    "clienttype": "tcp", "tcpHost": "192.168.1.10", "tcpPort": 502,
    "tcpType": "DEFAULT", "unit_id": 1 },
  { "id": "g1", "type": "modbus-getter", "z": "f1", "server": "c1",
    "dataType": "HoldingRegister", "adr": "0", "quantity": "3",
    "wires": [["r1"], []] },
  { "id": "r1", "type": "modbus-response", "z": "f1" },
  { "id": "i1", "type": "inject", "z": "f1", "repeat": "5", "once": true,
    "props": [{ "p": "payload" }], "payload": "", "payloadType": "date",
    "wires": [["g1"]] }
]
```

Node ids in a real flow are 16-hex-digit `ElementId`s; the editor creates them for you.

## Out of scope

These upstream features are deliberately not offered, and configurations that select them
fail deployment with `EdgelinkError::NotSupported`:

- serial/RTU and ASCII transports, RTU-over-TCP (`tcpType`), TLS;
- `bufferCommands: false` (parallel, unqueued requests);
- `enableDeformedMessages` (a `modbus-serial` extension) and the `modbus-io-config` IO mapping;
- `modbus-read` (periodic polling), the flex/dynamic node family (`modbus-flex-getter`,
  `modbus-flex-write`, `modbus-flex-sequencer`, `modbus-flex-fc`, `modbus-flex-connector`),
  `modbus-server`, `modbus-queue-info`, `modbus-response-filter`.

Polling is covered by an `inject` node with a repeat interval feeding a `modbus-getter`.

## Editor assets and tests

`editor/` contains the palette HTML, the `modbus.png` icon and the merged `modbus-contrib`
locale (`en-US`, `de-DE`) from upstream (BSD-3-Clause, see `editor/LICENSE`). `build.rs`
copies them into `target/ui_static/nodes|icons|locales/node-red-contrib-modbus`, so the nodes
appear in the "modbus" palette category.

The upstream mocha suite mocks the internal client and queue, so there is no `it()` corpus
that `scripts/specs_diff.py` can compare against. The observable contract is covered
end-to-end instead:

```console
cargo build -p edgelink-pymod
python -m pytest tests/nodes/modbus/test_modbus_nodes.py -v
```

The tests start a real Modbus TCP server (`tests/nodes/modbus/modbus_server.py`) and assert
reads, writes, unit ids, message shapes, exceptions, timeouts, `emptyMsgOnFail`,
`keepMsgProperties`, statuses and the deploy-time rejections above.
