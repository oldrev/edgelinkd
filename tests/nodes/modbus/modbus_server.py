"""A tiny Modbus TCP server used by the modbus node tests.

The Rust nodes speak real Modbus TCP; the tests therefore run against a real socket rather
than mocking the client. The server stores coils/registers per unit id and can answer with a
Modbus exception, stay silent (to exercise timeouts), answer late or in two halves (to
exercise responses that straddle a client timeout), and records every received PDU and every
accepted connection so a test can assert what actually went on the wire.
"""

import asyncio
import struct
from contextlib import suppress


class ModbusTestServer:
    def __init__(self):
        self.holding = {}
        self.input_registers = {}
        self.coils = {}
        self.discrete_inputs = {}
        self.requests = []
        self.exception_for = {}
        self.silent_fcs = set()
        # function code -> seconds: the next response for that function is sent this late
        self.delay_once = {}
        # function code -> seconds: the next response for that function is sent as its first
        # four bytes, then the rest this many seconds later
        self.split_once = {}
        self.connections = 0
        self._server = None
        self.port = None

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, *exc_info):
        await self.stop()

    async def start(self):
        self._server = await asyncio.start_server(self._handle_client, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def stop(self):
        self._server.close()
        await self._server.wait_closed()

    async def _handle_client(self, reader, writer):
        self.connections += 1
        try:
            while True:
                header = await reader.readexactly(7)
                transaction_id, protocol_id, length, unit_id = struct.unpack(">HHHB", header)
                assert protocol_id == 0
                pdu = await reader.readexactly(length - 1)
                self.requests.append((unit_id, pdu[0], pdu))
                if pdu[0] in self.silent_fcs:
                    continue
                response = self._respond(unit_id, pdu)
                if response is None:
                    continue
                frame = struct.pack(">HHHB", transaction_id, 0, len(response) + 1, unit_id) + response
                if pdu[0] in self.delay_once:
                    await asyncio.sleep(self.delay_once.pop(pdu[0]))
                if pdu[0] in self.split_once:
                    writer.write(frame[:4])
                    await writer.drain()
                    await asyncio.sleep(self.split_once.pop(pdu[0]))
                    frame = frame[4:]
                writer.write(frame)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()
            with suppress(Exception):
                await writer.wait_closed()

    def _respond(self, unit_id, pdu):
        function = pdu[0]
        if function in self.exception_for:
            return struct.pack(">BB", function | 0x80, self.exception_for[function])

        if function in (1, 2):
            address, quantity = struct.unpack(">HH", pdu[1:5])
            store = self.coils if function == 1 else self.discrete_inputs
            data = bytearray((quantity + 7) // 8)
            for index in range(quantity):
                if store.get((unit_id, address + index), False):
                    data[index // 8] |= 1 << (index % 8)
            return struct.pack(">BB", function, len(data)) + bytes(data)

        if function in (3, 4):
            address, quantity = struct.unpack(">HH", pdu[1:5])
            store = self.holding if function == 3 else self.input_registers
            values = [store.get((unit_id, address + index), 0) for index in range(quantity)]
            return struct.pack(">BB", function, quantity * 2) + b"".join(struct.pack(">H", value) for value in values)

        if function == 5:
            address, value = struct.unpack(">HH", pdu[1:5])
            self.coils[(unit_id, address)] = value == 0xFF00
            return pdu[:5]

        if function == 6:
            address, value = struct.unpack(">HH", pdu[1:5])
            self.holding[(unit_id, address)] = value
            return pdu[:5]

        if function == 15:
            address, quantity, byte_count = struct.unpack(">HHB", pdu[1:6])
            data = pdu[6 : 6 + byte_count]
            for index in range(quantity):
                self.coils[(unit_id, address + index)] = bool(data[index // 8] & (1 << (index % 8)))
            return pdu[:5]

        if function == 16:
            address, quantity, byte_count = struct.unpack(">HHB", pdu[1:6])
            data = pdu[6 : 6 + byte_count]
            for index in range(quantity):
                self.holding[(unit_id, address + index)] = struct.unpack(">H", data[index * 2 : index * 2 + 2])[0]
            return pdu[:5]

        return struct.pack(">BB", function | 0x80, 1)

    def functions_seen(self):
        return [function for _unit, function, _pdu in self.requests]
