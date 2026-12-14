"""End-to-end tests for the Modbus TCP client nodes.

`node-red-contrib-modbus`'s own mocha suite mocks its internal state machine, queue and
`modbus-serial` client, so there is no upstream `it()` corpus that can be ported title for
title. These tests instead drive the real Rust nodes against a real Modbus TCP server
(`modbus_server.py`) and assert the observable Node-RED contract: message shapes, the
`modbusRequest`/`responseBuffer` fields, address/quantity validation, per-unit addressing,
writes on both outputs, `emptyMsgOnFail`, `keepMsgProperties`, status reporting and the
fail-loudly rejection of unsupported transports/options.
"""

import pytest

from tests import *
from tests.nodes.modbus.modbus_server import ModbusTestServer


def _client(port, **overrides):
    config = {
        "id": red_id("client"),
        "type": "modbus-client",
        "name": "modbusClient",
        "clienttype": "tcp",
        "tcpHost": "127.0.0.1",
        "tcpPort": port,
        "tcpType": "DEFAULT",
        "unit_id": 1,
        "clientTimeout": 1000,
        "reconnectTimeout": 2000,
        "commandDelay": 1,
        "bufferCommands": True,
    }
    config.update(overrides)
    return config


def _getter_flow(port, *, data_type="HoldingRegister", adr="0", quantity="1", wires=None, client=None, **node):
    flow = [{"id": red_id("tab"), "type": "tab", "label": "modbus"}]
    flow.append(_client(port, **(client or {})))
    getter = {
        "id": red_id("getter"),
        "type": "modbus-getter",
        "z": red_id("tab"),
        "name": "modbusGetter",
        "server": red_id("client"),
        "dataType": data_type,
        "adr": adr,
        "quantity": quantity,
        "wires": wires if wires is not None else [[red_id("out1")], [red_id("out2")]],
    }
    getter.update(node)
    flow.append(getter)
    flow.append({"id": red_id("out1"), "type": "test-once", "z": red_id("tab")})
    flow.append({"id": red_id("out2"), "type": "test-once", "z": red_id("tab")})
    return flow


def _write_flow(port, *, data_type, adr="0", quantity="1", client=None, **node):
    flow = [{"id": red_id("tab"), "type": "tab", "label": "modbus"}]
    flow.append(_client(port, **(client or {})))
    write = {
        "id": red_id("write"),
        "type": "modbus-write",
        "z": red_id("tab"),
        "name": "modbusWrite",
        "server": red_id("client"),
        "dataType": data_type,
        "adr": adr,
        "quantity": quantity,
        "wires": [[red_id("out1")], [red_id("out2")]],
    }
    write.update(node)
    flow.append(write)
    flow.append({"id": red_id("out1"), "type": "test-once", "z": red_id("tab")})
    flow.append({"id": red_id("out2"), "type": "test-once", "z": red_id("tab")})
    return flow


def _pick(msgs, key):
    for msg in msgs:
        if key in msg:
            return msg
    raise AssertionError(f"no message carrying {key!r}: {msgs}")


def _inject(node_name, payload):
    return [{"nid": red_id(node_name), "msg": {"payload": payload}}]


@pytest.mark.describe("modbus TCP client nodes")
class TestModbusNodes:
    @pytest.mark.asyncio
    @pytest.mark.it("should read holding registers with FC3")
    async def test_0001(self):
        async with ModbusTestServer() as server:
            server.holding.update({(1, 0): 100, (1, 1): 200, (1, 2): 300})
            flows = _getter_flow(server.port, adr="0", quantity="3")
            msgs = await run_flow_with_msgs_ntimes(
                flows, _inject("getter", "go"), 2, injectee_node_id=red_id("getter")
            )

        primary = _pick(msgs, "responseBuffer")
        raw = _pick(msgs, "values")
        assert primary["payload"] == [100, 200, 300]
        assert primary["topic"] == red_id("getter")
        assert primary["modbusRequest"]["fc"] == 3
        assert primary["modbusRequest"]["address"] == "0"
        assert primary["modbusRequest"]["quantity"] == "3"
        assert primary["modbusRequest"]["unitid"] == 1
        assert raw["payload"]["data"] == [100, 200, 300]
        assert raw["payload"]["fc"] == 3
        assert raw["values"] == [100, 200, 300]
        assert "responseBuffer" not in raw
        assert server.functions_seen() == [3]

    @pytest.mark.asyncio
    @pytest.mark.it("should read coils as booleans with FC1")
    async def test_0002(self):
        async with ModbusTestServer() as server:
            server.coils.update({(1, 5): True, (1, 6): False, (1, 7): True})
            flows = _getter_flow(server.port, data_type="Coil", adr="5", quantity="3")
            msgs = await run_flow_with_msgs_ntimes(
                flows, _inject("getter", "go"), 2, injectee_node_id=red_id("getter")
            )

        primary = _pick(msgs, "responseBuffer")
        assert primary["payload"] == [True, False, True]
        assert primary["modbusRequest"]["fc"] == 1
        assert server.functions_seen() == [1]

    @pytest.mark.asyncio
    @pytest.mark.it("should read input registers with FC4 and discrete inputs with FC2")
    async def test_0003(self):
        async with ModbusTestServer() as server:
            server.input_registers.update({(1, 10): 7, (1, 11): 8})
            server.discrete_inputs.update({(1, 10): True, (1, 11): False})
            flows = _getter_flow(server.port, data_type="InputRegister", adr="10", quantity="2")
            msgs = await run_flow_with_msgs_ntimes(
                flows, _inject("getter", "go"), 2, injectee_node_id=red_id("getter")
            )
            assert _pick(msgs, "responseBuffer")["payload"] == [7, 8]
            assert _pick(msgs, "responseBuffer")["modbusRequest"]["fc"] == 4

            flows = _getter_flow(server.port, data_type="Input", adr="10", quantity="2")
            msgs = await run_flow_with_msgs_ntimes(
                flows, _inject("getter", "go"), 2, injectee_node_id=red_id("getter")
            )
            assert _pick(msgs, "responseBuffer")["payload"] == [True, False]
            assert server.functions_seen() == [4, 2]

    @pytest.mark.asyncio
    @pytest.mark.it("should use the configured unit id")
    async def test_0004(self):
        async with ModbusTestServer() as server:
            server.holding[(7, 0)] = 4242
            flows = _getter_flow(server.port, client={"unit_id": 7})
            msgs = await run_flow_with_msgs_ntimes(
                flows, _inject("getter", "go"), 2, injectee_node_id=red_id("getter")
            )

        assert _pick(msgs, "responseBuffer")["payload"] == [4242]
        assert _pick(msgs, "responseBuffer")["modbusRequest"]["unitid"] == 7
        assert server.requests[0][0] == 7

    @pytest.mark.asyncio
    @pytest.mark.it("should write a holding register with FC6")
    async def test_0005(self):
        async with ModbusTestServer() as server:
            flows = _write_flow(server.port, data_type="HoldingRegister", adr="1", quantity="1")
            msgs = await run_flow_with_msgs_ntimes(
                flows, _inject("write", 1234), 2, injectee_node_id=red_id("write")
            )

        assert server.holding[(1, 1)] == 1234
        primary = _pick(msgs, "responseBuffer")
        assert primary["payload"]["value"] == 1234
        assert primary["payload"]["fc"] == 6
        assert primary["payload"]["address"] == "1"
        assert primary["payload"]["quantity"] == "1"
        assert primary["input"]["topic"] == red_id("write")
        assert _pick(msgs, "values")["payload"]["data"] == [1, 1234]
        assert server.functions_seen() == [6]

    @pytest.mark.asyncio
    @pytest.mark.it("should write multiple registers with FC16")
    async def test_0006(self):
        async with ModbusTestServer() as server:
            flows = _write_flow(server.port, data_type="MHoldingRegisters", adr="10", quantity="3")
            msgs = await run_flow_with_msgs_ntimes(
                flows, _inject("write", [11, 22, 33]), 2, injectee_node_id=red_id("write")
            )

        assert [server.holding[(1, 10 + index)] for index in range(3)] == [11, 22, 33]
        assert _pick(msgs, "responseBuffer")["payload"]["fc"] == 16
        assert _pick(msgs, "values")["payload"]["data"] == [10, 3]
        assert server.functions_seen() == [16]

    @pytest.mark.asyncio
    @pytest.mark.it("should write a coil with FC5 and treat the string zero as false")
    async def test_0007(self):
        async with ModbusTestServer() as server:
            server.coils[(1, 0)] = True
            flows = _write_flow(server.port, data_type="Coil", adr="0", quantity="1")
            msgs = await run_flow_with_msgs_ntimes(
                flows, _inject("write", {"value": "0"}), 2, injectee_node_id=red_id("write")
            )

        assert server.coils[(1, 0)] is False
        assert _pick(msgs, "values")["payload"]["data"] == [0, 0]
        assert server.functions_seen() == [5]

    @pytest.mark.asyncio
    @pytest.mark.it("should reject a payload whose length does not match the configured quantity")
    async def test_0008(self):
        async with ModbusTestServer() as server:
            flows = _write_flow(
                server.port, data_type="MHoldingRegisters", adr="0", quantity="3", emptyMsgOnFail=True
            )
            msgs = await run_flow_with_msgs_ntimes(
                flows, _inject("write", [1, 2]), 2, injectee_node_id=red_id("write")
            )

        assert server.requests == []
        for msg in msgs:
            assert msg["payload"] == ""
            assert "Quantity should be less or equal to register payload array length" in msg["error"]["message"]

    @pytest.mark.asyncio
    @pytest.mark.it("should surface a Modbus exception response")
    async def test_0009(self):
        async with ModbusTestServer() as server:
            server.exception_for[3] = 2
            flows = _getter_flow(server.port, emptyMsgOnFail=True)
            msgs = await run_flow_with_msgs_ntimes(
                flows, _inject("getter", "go"), 2, injectee_node_id=red_id("getter")
            )

        for msg in msgs:
            assert msg["payload"] == ""
            assert "exception 2" in msg["error"]["message"]
            assert "illegal data address" in msg["error"]["message"]

    @pytest.mark.asyncio
    @pytest.mark.it("should report a connection timeout")
    async def test_0010(self):
        async with ModbusTestServer() as server:
            server.silent_fcs.add(3)
            flows = _getter_flow(server.port, emptyMsgOnFail=True, client={"clientTimeout": 200})
            msgs = await run_flow_with_msgs_ntimes(
                flows, _inject("getter", "go"), 2, injectee_node_id=red_id("getter")
            )

        for msg in msgs:
            assert msg["payload"] == ""
            assert "Timed out" in msg["error"]["message"]

    @pytest.mark.asyncio
    @pytest.mark.it("should keep the input message properties when asked")
    async def test_0011(self):
        async with ModbusTestServer() as server:
            server.holding[(1, 0)] = 1
            flows = _getter_flow(server.port, keepMsgProperties=True, wires=[[red_id("out1")], []])
            msgs = await run_flow_with_msgs_ntimes(
                flows,
                [{"nid": red_id("getter"), "msg": {"payload": "go", "custom": "kept", "topic": "t"}}],
                1,
                injectee_node_id=red_id("getter"),
            )

        assert msgs[0]["custom"] == "kept"
        assert msgs[0]["topic"] == "t"
        assert msgs[0]["payload"] == [1]

    @pytest.mark.asyncio
    @pytest.mark.it("should drop the input message properties by default")
    async def test_0012(self):
        async with ModbusTestServer() as server:
            server.holding[(1, 0)] = 1
            flows = _getter_flow(server.port, wires=[[red_id("out1")], []])
            msgs = await run_flow_with_msgs_ntimes(
                flows,
                [{"nid": red_id("getter"), "msg": {"payload": "go", "custom": "dropped", "topic": "t"}}],
                1,
                injectee_node_id=red_id("getter"),
            )

        assert "custom" not in msgs[0]
        assert msgs[0]["topic"] == "t"
        assert msgs[0]["payload"] == [1]

    @pytest.mark.asyncio
    @pytest.mark.it("should ignore messages without a payload")
    async def test_0013(self):
        async with ModbusTestServer() as server:
            server.holding[(1, 0)] = 9
            flows = _getter_flow(server.port, wires=[[red_id("out1")], []])
            # The payload-less message must be dropped; only the following valid message may
            # reach the Modbus server and the output.
            msgs = await run_flow_with_msgs_ntimes(
                flows,
                [
                    {"nid": red_id("getter"), "msg": {"topic": "no payload"}},
                    {"nid": red_id("getter"), "msg": {"payload": "go"}},
                ],
                1,
                injectee_node_id=red_id("getter"),
            )

        assert msgs[0]["payload"] == [9]
        assert len(server.requests) == 1

    @pytest.mark.asyncio
    @pytest.mark.it("should show the response in the modbus-response status")
    async def test_0014(self):
        async with ModbusTestServer() as server:
            server.holding.update({(1, 0): 5, (1, 1): 6})
            flows = [
                {"id": red_id("tab"), "type": "tab"},
                _client(server.port),
                {
                    "id": red_id("getter"),
                    "type": "modbus-getter",
                    "z": red_id("tab"),
                    "server": red_id("client"),
                    "dataType": "HoldingRegister",
                    "adr": "0",
                    "quantity": "2",
                    "wires": [[red_id("response")], [red_id("out2")]],
                },
                {"id": red_id("response"), "type": "modbus-response", "z": red_id("tab"), "registerShowMax": 20},
                {"id": red_id("out2"), "type": "test-once", "z": red_id("tab")},
            ]
            # The raw output gives the test a completion signal; modbus-response has no outputs.
            await run_flow_with_msgs_ntimes(flows, _inject("getter", "go"), 1, injectee_node_id=red_id("getter"))

        statuses = take_status_messages()
        response_statuses = [entry for entry in statuses if entry["sender_id"] == red_id("response")]
        assert any(status["status"]["text"] == "[5,6]" for status in response_statuses), response_statuses

    @pytest.mark.asyncio
    @pytest.mark.it("should refuse the serial transport at deploy time")
    async def test_0015(self):
        async with ModbusTestServer() as server:
            flows = _getter_flow(server.port, client={"clienttype": "serial"})
            with pytest.raises(RuntimeError, match="only the Modbus TCP transport is supported"):
                await run_flow_with_msgs_ntimes(flows, _inject("getter", "go"), 1, injectee_node_id=red_id("getter"))

    @pytest.mark.asyncio
    @pytest.mark.it("should refuse RTU-over-TCP at deploy time")
    async def test_0016(self):
        async with ModbusTestServer() as server:
            flows = _getter_flow(server.port, client={"tcpType": "MODBUS-RTU"})
            with pytest.raises(RuntimeError, match="tcpType='MODBUS-RTU'"):
                await run_flow_with_msgs_ntimes(flows, _inject("getter", "go"), 1, injectee_node_id=red_id("getter"))

    @pytest.mark.asyncio
    @pytest.mark.it("should refuse parallel unqueued commands at deploy time")
    async def test_0017(self):
        async with ModbusTestServer() as server:
            flows = _getter_flow(server.port, client={"bufferCommands": False})
            with pytest.raises(RuntimeError, match="bufferCommands=false"):
                await run_flow_with_msgs_ntimes(flows, _inject("getter", "go"), 1, injectee_node_id=red_id("getter"))

    @pytest.mark.asyncio
    @pytest.mark.it("should refuse the IO-file mapping at deploy time")
    async def test_0018(self):
        async with ModbusTestServer() as server:
            flows = _getter_flow(server.port, useIOFile=True)
            with pytest.raises(RuntimeError, match="modbus-io-config"):
                await run_flow_with_msgs_ntimes(flows, _inject("getter", "go"), 1, injectee_node_id=red_id("getter"))

    @pytest.mark.asyncio
    @pytest.mark.it("should write multiple coils with FC15")
    async def test_0019(self):
        async with ModbusTestServer() as server:
            flows = _write_flow(server.port, data_type="MCoils", adr="4", quantity="3")
            msgs = await run_flow_with_msgs_ntimes(
                flows, _inject("write", [True, False, True]), 2, injectee_node_id=red_id("write")
            )

        assert [server.coils[(1, 4 + index)] for index in range(3)] == [True, False, True]
        assert _pick(msgs, "values")["payload"]["data"] == [4, 3]
        assert server.functions_seen() == [15]

    @pytest.mark.asyncio
    @pytest.mark.it("should report a refused connection")
    async def test_0020(self):
        async with ModbusTestServer() as server:
            port = server.port
        # The server is closed now, so the connect is refused rather than answered.
        flows = _getter_flow(port, emptyMsgOnFail=True, client={"clientTimeout": 500})
        msgs = await run_flow_with_msgs_ntimes(
            flows, _inject("getter", "go"), 2, injectee_node_id=red_id("getter")
        )

        for msg in msgs:
            assert msg["payload"] == ""
            assert "connect to 127.0.0.1" in msg["error"]["message"]

    @pytest.mark.asyncio
    @pytest.mark.it("should summarise a long response in the modbus-response status")
    async def test_0021(self):
        async with ModbusTestServer() as server:
            server.holding.update({(1, 0): 5, (1, 1): 6})
            flows = [
                {"id": red_id("tab"), "type": "tab"},
                _client(server.port),
                {
                    "id": red_id("getter"),
                    "type": "modbus-getter",
                    "z": red_id("tab"),
                    "server": red_id("client"),
                    "dataType": "HoldingRegister",
                    "adr": "0",
                    "quantity": "2",
                    "wires": [[red_id("out1")], [red_id("response")]],
                },
                {"id": red_id("response"), "type": "modbus-response", "z": red_id("tab"), "registerShowMax": 1},
                {"id": red_id("out1"), "type": "test-once", "z": red_id("tab")},
            ]
            await run_flow_with_msgs_ntimes(flows, _inject("getter", "go"), 1, injectee_node_id=red_id("getter"))

        statuses = take_status_messages()
        response_statuses = [entry for entry in statuses if entry["sender_id"] == red_id("response")]
        assert any(
            status["status"]["text"] == "active got length: 2" for status in response_statuses
        ), response_statuses

    @pytest.mark.asyncio
    @pytest.mark.it("should not require a quantity for single-register writes")
    async def test_0022(self):
        async with ModbusTestServer() as server:
            # Upstream echoes `quantity` but never validates it for FC5/FC6; an empty value
            # (the editor's default) must not block the write or the deployment.
            flows = _write_flow(server.port, data_type="HoldingRegister", adr="2", quantity="")
            msgs = await run_flow_with_msgs_ntimes(
                flows, _inject("write", 77), 2, injectee_node_id=red_id("write")
            )

        assert server.holding[(1, 2)] == 77
        assert _pick(msgs, "responseBuffer")["payload"]["quantity"] == ""
