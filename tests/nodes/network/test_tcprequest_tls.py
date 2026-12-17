"""TLS for the `tcp request` node through a `tls-config` node.

Upstream's 31-tcprequest_spec.js has no TLS cases, so these are EdgeLinkd's own tests and are
not registered in scripts/specs_diff.json. One deliberate difference from Node-RED: upstream's
tcp request never checks the server certificate and sends no SNI, while EdgeLinkd honours the
tls-config `verifyservercert` and `servername` settings.

The certificates live in tests/data/tls (regenerate with generate.sh there).
"""
import asyncio
import os
import ssl

import pytest

from tests import *

TLS_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..', 'data', 'tls'))


def _tls_file(name: str) -> str:
    return os.path.join(TLS_DIR, name)


def _read_tls_file(name: str) -> str:
    with open(_tls_file(name), encoding='ascii') as f:
        return f.read()


async def _start_tls_echo_server(require_client_cert: bool = False):
    """A TLS server that answers `ACK:<request>`; returns it, its port and the SNI names it saw."""
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(_tls_file('server.pem'), _tls_file('server.key'))
    if require_client_cert:
        ctx.verify_mode = ssl.CERT_REQUIRED
        ctx.load_verify_locations(_tls_file('ca.pem'))
    sni_names = []
    ctx.sni_callback = lambda _sock, name, _ctx: sni_names.append(name)

    async def handle_echo(reader, writer):
        try:
            data = await reader.read(1024)
            writer.write(f"ACK:{data.decode()}".encode())
            await writer.drain()
            writer.close()
            await writer.wait_closed()
        except (ConnectionError, ssl.SSLError):
            pass

    server = await asyncio.start_server(handle_echo, '127.0.0.1', 0, ssl=ctx)
    port = server.sockets[0].getsockname()[1]
    return server, port, sni_names


def _flows(port: int, tls_node: dict, out: str = "time", splitc: str = "0") -> list[dict]:
    tls = {"id": "9", "type": "tls-config", "name": "", "cert": "", "key": "", "ca": "",
           "certname": "", "keyname": "", "caname": "", "servername": "", "verifyservercert": True,
           "alpnprotocol": ""}
    tls.update(tls_node)
    return [
        {"id": "0", "type": "tab"},
        tls,
        {"id": "1", "type": "tcp request", "z": "0", "server": "localhost", "port": str(port), "out": out,
         "ret": "string", "splitc": splitc, "tls": "9", "wires": [["2"]]},
        {"id": "2", "type": "test-once", "z": "0"},
    ]


async def _close(server):
    server.close()
    # A refused handshake can leave a connection open; do not wait on it.
    if hasattr(server, 'close_clients'):
        server.close_clients()
    try:
        await asyncio.wait_for(server.wait_closed(), 1.0)
    except asyncio.TimeoutError:
        pass


@pytest.mark.describe('TCP Request Node TLS')
class TestTcpRequestTls:

    @pytest.mark.asyncio
    @pytest.mark.it('connects when the CA file signs the server certificate, and sends the host as SNI')
    async def test_ca_file_verifies_server(self):
        server, port, sni_names = await _start_tls_echo_server()
        flows = _flows(port, {"ca": _tls_file('ca.pem')})
        msgs = await run_flow_with_msgs_ntimes(flows, [{"payload": "foo", "topic": "bar"}], 1)
        await _close(server)
        assert msgs[0]["payload"] == "ACK:foo"
        assert msgs[0]["topic"] == "bar"
        assert sni_names == ["localhost"]

    @pytest.mark.asyncio
    @pytest.mark.it('connects with an inline CA from the credentials')
    async def test_inline_ca_verifies_server(self):
        server, port, _ = await _start_tls_echo_server()
        flows = _flows(port, {"credentials": {"cadata": _read_tls_file('ca.pem')}})
        msgs = await run_flow_with_msgs_ntimes(flows, [{"payload": "foo"}], 1)
        await _close(server)
        assert msgs[0]["payload"] == "ACK:foo"

    @pytest.mark.asyncio
    @pytest.mark.it('keeps the connection in stay connected mode')
    async def test_stay_connected(self):
        server, port, _ = await _start_tls_echo_server()
        flows = _flows(port, {"ca": _tls_file('ca.pem')}, out="sit")
        msgs = await run_flow_with_msgs_ntimes(flows, [{"payload": "foo"}], 1)
        await _close(server)
        assert msgs[0]["payload"] == "ACK:foo"

    @pytest.mark.asyncio
    # The run stops about 4 s after a failed connect, as it does for a refused plain TCP connect.
    @pytest.mark.timeout(10)
    @pytest.mark.it('refuses a server certificate from an untrusted CA')
    async def test_untrusted_ca_is_refused(self):
        server, port, _ = await _start_tls_echo_server()
        flows = _flows(port, {"ca": _tls_file('other-ca.pem')})
        msgs = await run_flow_for_seconds(flows, [{"payload": "foo"}], 1.0)
        statuses = take_status_messages()
        await _close(server)
        assert msgs == []
        texts = [s["status"].get("text") or "" for s in statuses]
        assert any("certificate" in t.lower() for t in texts), texts

    @pytest.mark.asyncio
    @pytest.mark.it('connects to an untrusted server when verifyservercert is off, and sends the servername')
    async def test_verify_off_and_servername(self):
        server, port, sni_names = await _start_tls_echo_server()
        flows = _flows(port, {"ca": _tls_file('other-ca.pem'), "verifyservercert": False,
                              "servername": "device.example.test"})
        msgs = await run_flow_with_msgs_ntimes(flows, [{"payload": "foo"}], 1)
        await _close(server)
        assert msgs[0]["payload"] == "ACK:foo"
        assert sni_names == ["device.example.test"]

    @pytest.mark.asyncio
    @pytest.mark.it('presents the client certificate and key')
    async def test_client_certificate(self):
        server, port, _ = await _start_tls_echo_server(require_client_cert=True)
        flows = _flows(port, {"ca": _tls_file('ca.pem'), "cert": _tls_file('client.pem'),
                              "key": _tls_file('client.key')})
        msgs = await run_flow_with_msgs_ntimes(flows, [{"payload": "foo"}], 1)
        await _close(server)
        assert msgs[0]["payload"] == "ACK:foo"

    @pytest.mark.asyncio
    @pytest.mark.it('fails the deploy for options it does not support')
    async def test_unsupported_options_fail_deploy(self):
        unsupported = [
            {"certType": "env", "caEnv": "CA_PEM"},
            {"certType": "pfx"},
            {"cert": _tls_file('client.pem'), "key": _tls_file('client.key'),
             "credentials": {"passphrase": "secret"}},
        ]
        for tls_node in unsupported:
            with pytest.raises(Exception, match="Not supported"):
                await run_flow_with_msgs_ntimes(_flows(1, tls_node), [{"payload": "foo"}], 1)

    @pytest.mark.asyncio
    @pytest.mark.it('fails the deploy when the tls node does not exist')
    async def test_missing_tls_node_fails_deploy(self):
        flows = _flows(1, {})
        flows[2]["tls"] = "deadbeef"
        with pytest.raises(Exception, match="tls"):
            await run_flow_with_msgs_ntimes(flows, [{"payload": "foo"}], 1)
