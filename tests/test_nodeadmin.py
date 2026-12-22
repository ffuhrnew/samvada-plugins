"""nodeadmin in a real samvada core (fake engine) against a small simulated node, no radio."""
from pathlib import Path

from aiohttp.test_utils import TestClient, TestServer
from samvada.api import create_app
from samvada.testing import build_app, run

ROOT = Path(__file__).parent.parent
DEST = "d" * 32


class Node:
    def __init__(self, namespaces=2, only_single=False):
        self.ids = list(range(1, namespaces + 1))
        self.only_single = only_single  # answer GetSchema only for one namespace at a time
        self.version = 1
        self.schema_requests = []
        self.timeout_error = None

    def wire(self, dest, identity, data, timeout):
        op, seq = data[0], data[1]
        payload = data[2] if len(data) > 2 else None
        body = {}
        if op == 2:  # GetInfo
            body = {1: "test", 2: 1, 3: False}
        elif op == 3:  # GetCapabilities
            body = [{1: n, 2: "NS%d" % n, 5: 1, 6: 100 * self.version + n} for n in self.ids]
        elif op == 1:  # GetSchema
            part = payload[1]
            self.schema_requests.append(list(part))
            if self.only_single and len(part) > 1:
                raise self.timeout_error("no answer", timeout=True)
            body = [[n, "NS%d" % n, 0, [{1: 1, 2: "F%d-v%d" % (n, self.version), 3: 4, 4: 0}]] for n in part]
        elif op == 4:  # GetState
            body = {1: {n: {1: "x"} for n in self.ids}, 2: {}}
        return [100, seq, body]


def start(tmp_path, node):
    core = build_app(tmp_path, plugin_dirs=[ROOT])
    core.host.start()
    assert not core.host.errors
    core.host.enable("nodeadmin")
    mod = core.host.active["nodeadmin"].loaded.plugin.reg.pages[0][3].__globals__
    host = mod["_Host"](core.host.active["nodeadmin"].ctx)
    backend = mod["provision"].ProvisionBackend(host, wire=node.wire)
    backend.SCHEMA_PAUSE = backend.SCHEMA_ROUND_PAUSE = 0
    node.timeout_error = mod["provision"].ProvisionError
    mod["_state"] = mod["State"](backend, host)
    return core, mod, backend


def test_every_namespace_is_eventually_asked_alone(tmp_path):
    async def go():
        node = Node(namespaces=10, only_single=True)
        core, _mod, backend = start(tmp_path, node)
        assert len(backend.schema(DEST, "plugin")) == 10
        core.host.disable("nodeadmin")
    run(go())


def test_load_reload_and_forget(tmp_path):
    async def go():
        node = Node()
        core, mod, backend = start(tmp_path, node)
        async with TestClient(TestServer(create_app(core))) as client:
            async def act(name, **values):
                r = await client.post("/api/v1/plugins/nodeadmin/actions/" + name, json=values)
                assert r.status == 200, await r.text()
                if mod["_state"].thread:
                    mod["_state"].thread.join(30)
                r = await client.get("/api/v1/plugins/nodeadmin/page")
                return str(await r.json())

            await act("open", hash=DEST)
            assert "nothing stored" in await act("load")
            assert "F1-v1" in await act("fetch_schema", window="2")
            node.version = 2
            assert "F1-v1" in await act("load")  # outdated schema is used as it is
            assert "outdated" in await act("load")
            assert "Please confirm" in await act("reload_schema", window="1")
            page = await act("reload_schema", window="1", confirmed=True)
            assert "F1-v2" in page and "current" in page
            assert "Please confirm" in await act("forget")
            assert "Node forgotten" in await act("forget", confirmed=True)
            assert not backend.cache_info(DEST)["present"]
            assert DEST not in [n["hash"] for n in backend.state()["nodes"]]
        core.host.disable("nodeadmin")
    run(go())
