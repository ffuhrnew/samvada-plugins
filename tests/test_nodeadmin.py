"""Runs the plugin in a real samvada core (fake engine) against bindu's simulated node."""
import importlib.util
import os
import sys
import threading
from pathlib import Path

from aiohttp.test_utils import TestClient, TestServer
from samvada.api import create_app
from samvada.testing import build_app, run

HERE = Path(__file__).parent
BINDU = Path(os.environ.get("BINDU_SRC", HERE.parent / "bindu"))
spec = importlib.util.spec_from_file_location("fakedevice", BINDU / "tests" / "fakedevice.py")
fakedevice = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fakedevice)
DEST = "d" * 32


def test_flow(tmp_path):
    async def go():
        core = build_app(tmp_path, plugin_dirs=[HERE])
        core.host.start()
        assert not core.host.errors
        core.host.enable("nodeadmin")
        mod = sys.modules.get("x") or core.host.active["nodeadmin"].loaded.plugin.reg.pages[0][3].__globals__
        ctx = core.host.active["nodeadmin"].ctx
        device = fakedevice.FakeDevice()
        host = mod["_Host"](ctx)
        backend = mod["provision"].ProvisionBackend(host, wire=lambda d, i, data, t: device.handle(data))
        mod["_state"] = mod["State"](backend, host)

        async with TestClient(TestServer(create_app(core))) as client:
            async def act(name, **values):
                r = await client.post("/api/v1/plugins/nodeadmin/actions/" + name, json=values)
                assert r.status == 200, await r.text()
                if mod["_state"].thread:
                    mod["_state"].thread.join(30)
                r = await client.get("/api/v1/plugins/nodeadmin/page")
                return str(await r.json())

            assert "32 hex" in await act("open", hash="nope")
            await act("open", hash=DEST)
            assert "Node answers" in await act("ping")
            assert "No stored schema" in await act("load")
            assert "NODE-A" in await act("fetch_schema")
            assert "Nothing changed" in await act("set", f1="NODE-A", f2=True, f3="01" * 16)
            assert "Saved as draft: 1" in await act("set", f1="NODE-B", f2=True, f3="01" * 16)
            assert "Committed" in await act("commit")
            assert device.working[1][1] == "NODE-B"
            await act("namespace", ns=2)
            assert "Saved as draft: 1" in await act("set", f1=869400000, f2=0)
            assert "Please confirm" in await act("commit")
            assert device.working[2][1] == 869525000
            await act("commit", confirmed=True)
            assert device.working[2][1] == 869400000
            assert "Please confirm" in await act("reboot")
        core.host.disable("nodeadmin")
    run(go())
