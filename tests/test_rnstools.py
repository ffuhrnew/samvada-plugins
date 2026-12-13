"""Tests for the rnstools plugin against a real samvada core (samvada.testing) and a fake Reticulum.

No radio and no running Reticulum are needed: `FakeRNS` stands in for the `RNS` module that `ctx.rns.lib` returns.
Run with:  pytest tests
"""
from __future__ import annotations

import asyncio
import importlib.util
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from samvada.context import RnsFacade
from samvada.testing import KNOWN_PEER, build_app, run

PLUGIN_DIR = Path(__file__).resolve().parents[1]          # folder that contains rnstools/
PROBE_HASH = "d" * 32
PATH_HASH = "e" * 32
IDENTITY_HASH = b"\x11" * 16            # the identity the fake Reticulum has learned for every known destination


# -- a fake RNS module --------------------------------------------------------------------------------
class World:
    """What the fake Reticulum knows. Tests change these fields to steer the answers."""
    def __init__(self) -> None:
        self.running = True
        self.known = {bytes.fromhex(PROBE_HASH), bytes.fromhex(PATH_HASH), bytes.fromhex(KNOWN_PEER)}
        self.paths = {bytes.fromhex(PATH_HASH): {"hops": 3, "via": b"\x02" * 16, "interface": "TCPClientInterface[DP]"},
                      bytes.fromhex(PROBE_HASH): {"hops": 1, "via": b"\x03" * 16, "interface": "RNodeInterface[RNode]"}}
        self.identity_known = True
        self.reply = True                       # does the probe get a delivery proof?
        self.requested: list[bytes] = []
        self.sent_sizes: list[int] = []
        self.stats = {
            "transport_id": b"\x0a" * 16, "transport_uptime": 3725.0, "rxb": 2500, "txb": 1200, "rxs": 0, "txs": 0,
            "interfaces": [
                {"name": "RNodeInterface[RNode XIAO ESP32S3]", "short_name": "RNode XIAO ESP32S3",
                 "type": "RNodeInterface", "status": True, "mode": 1, "bitrate": 1760, "rxb": 2000, "txb": 1000,
                 "announce_queue": 0, "held_announces": 0, "frequency": 869462500, "bandwidth": 125000, "sf": 9,
                 "cr": 5, "txpower": 22, "airtime_short": 1.5, "airtime_long": 0.2, "channel_load_short": 3.0,
                 "channel_load_long": 1.0, "noise_floor": -112, "interference": None},
                {"name": "TCPClientInterface[DP]", "short_name": "DP", "type": "TCPClientInterface",
                 "status": False, "mode": 1, "bitrate": None, "rxb": 500, "txb": 200},
            ]}


def make_rns(world: World) -> SimpleNamespace:
    class Reticulum:
        @staticmethod
        def get_instance():
            return Instance() if world.running else None

    class Instance:
        def get_interface_stats(self): return world.stats
        def get_path_table(self, max_hops=None):
            return [{"hash": h, "timestamp": time.time(), "via": p["via"], "hops": p["hops"],
                     "expires": time.time() + 600, "interface": p["interface"]}
                    for h, p in world.paths.items() if max_hops is None or p["hops"] <= max_hops]
        def drop_path(self, h): return world.paths.pop(h, None) is not None
        def get_next_hop(self, h): return world.paths[h]["via"] if h in world.paths else None
        def get_next_hop_if_name(self, h): return world.paths[h]["interface"] if h in world.paths else "None"
        def get_first_hop_timeout(self, h): return 0.0
        def get_medium_path_timeout(self): return 0.0

    class Transport:
        @staticmethod
        def has_path(h): return h in world.paths
        @staticmethod
        def hops_to(h): return world.paths[h]["hops"] if h in world.paths else 128
        @staticmethod
        def request_path(h): world.requested.append(h)

    class Identity:
        @staticmethod
        def recall(h, from_identity_hash=False):
            if from_identity_hash:                     # a lookup by identity hash (what `rnid` tries second)
                return SimpleNamespace(hash=IDENTITY_HASH) if h == IDENTITY_HASH else None
            return SimpleNamespace(hash=IDENTITY_HASH) if world.identity_known and h in world.known else None

    class Destination:
        OUT, SINGLE = 0x02, 0x00
        @staticmethod
        def app_and_aspects_from_name(name):
            parts = name.split(".")
            return parts[0], tuple(parts[1:])
        def __init__(self, identity, direction, kind, app, *aspects):
            self.hash = bytes.fromhex(PROBE_HASH) if (app, aspects) == ("rnstransport", ("probe",)) else b"\x00" * 16

    class PacketReceipt:
        SENT, DELIVERED = 0x00, 0x01

    class Receipt:
        """SENT for 50 ms, then DELIVERED, but only while the world answers probes."""
        proof_packet = SimpleNamespace(rssi=-95.0, snr=7.5)

        def __init__(self) -> None:
            self.ready = time.monotonic() + 0.05

        def get_rtt(self) -> float: return 0.25

        @property
        def status(self) -> int:
            answered = world.reply and time.monotonic() >= self.ready
            return PacketReceipt.DELIVERED if answered else PacketReceipt.SENT

    class Packet:
        def __init__(self, destination, data): self.data = data
        def pack(self): pass
        def send(self):
            world.sent_sizes.append(len(self.data))
            return Receipt()

    iface_mode = SimpleNamespace(MODE_FULL=1, MODE_POINT_TO_POINT=4, MODE_ACCESS_POINT=2, MODE_ROAMING=3,
                                 MODE_BOUNDARY=5, MODE_GATEWAY=6)
    return SimpleNamespace(Reticulum=Reticulum, Transport=Transport, Identity=Identity, Destination=Destination,
                           Packet=Packet, PacketReceipt=PacketReceipt,
                           Interfaces=SimpleNamespace(Interface=SimpleNamespace(Interface=iface_mode)))


@pytest.fixture
def world(monkeypatch) -> World:
    w = World()
    fake = make_rns(w)
    monkeypatch.setattr(RnsFacade, "lib", property(lambda self: fake))
    return w


def load_adapter():
    spec = importlib.util.spec_from_file_location("rns_adapter_under_test", PLUGIN_DIR / "rnstools" / "rns_adapter.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["rns_adapter_under_test"] = module
    spec.loader.exec_module(module)
    return module


def start(tmp_path):
    app = build_app(tmp_path, plugin_dirs=[PLUGIN_DIR])
    app.host.start()
    app.host.enable("rnstools")
    return app


def module_globals(app) -> dict:
    """The plugin module's variables, so tests can shorten the limits (seconds -> milliseconds)."""
    return app.host.available["rnstools"].plugin.reg.pages[0][3].__globals__


def shorten(app) -> dict:
    g = module_globals(app)
    g["PROBE_SPACING"], g["RUN_COOLDOWN"], g["PATH_REQUEST_SPACING"] = 0.05, 0.0, 0.0
    g["_adapter"].PROBE_BASE_TIMEOUT = 0.5
    return g


def texts(page: dict) -> str:
    return " | ".join(str(c) for c in page["children"])


def table_rows(page: dict, columns_start: str) -> list[list]:
    for c in page["children"]:
        if c["type"] == "table" and c["columns"][0] == columns_start:
            return c["rows"]
    raise AssertionError(f"no table starting with {columns_start!r}")


# -- adapter --------------------------------------------------------------------------------------------
def test_parse_hash():
    a = load_adapter()
    assert a.parse_hash(" <" + "AB" * 16 + "> ") == bytes.fromhex("ab" * 16)
    for bad in ("", "xyz", "ab" * 15, "ab" * 17, None):
        with pytest.raises(a.AdapterError) as err:
            a.parse_hash(bad)
        assert err.value.code == "invalid_hash"


def test_adapter_stats_paths_and_drop(world):
    a = load_adapter()
    ad = a.RnsAdapter(make_rns(world))
    stats = ad.interface_stats()
    assert stats["transport_id"] == "0a" * 16 and len(stats["interfaces"]) == 2
    rnode, tcp = stats["interfaces"]
    assert rnode["online"] and rnode["mode"] == "full" and rnode["radio"]["sf"] == 9
    assert not tcp["online"] and tcp["radio"] is None
    paths = ad.paths()
    assert [p["hops"] for p in paths] == [1, 3]                       # nearest first
    assert [p["hops"] for p in ad.paths(max_hops=1)] == [1]
    info = ad.path_info(bytes.fromhex(PATH_HASH))
    assert info["has_path"] and info["hops"] == 3 and info["interface"] == "TCPClientInterface[DP]"
    assert ad.path_info(b"\x07" * 16)["has_path"] is False
    assert ad.drop_path(bytes.fromhex(PATH_HASH)) is True and ad.drop_path(bytes.fromhex(PATH_HASH)) is False


def test_adapter_without_reticulum(world):
    a = load_adapter()
    world.running = False
    with pytest.raises(a.AdapterError) as err:
        a.RnsAdapter(make_rns(world)).interface_stats()
    assert err.value.code == "no_instance"


# -- plugin pages -----------------------------------------------------------------------------------------
def test_plugin_has_one_page_per_tool(world, tmp_path):
    app = start(tmp_path)
    assert [(s["path"], s["title"]) for s in app.host.sidebar()] == [("/", "Status"), ("/paths", "Paths"),
                                                                     ("/probe", "Probe"), ("/console", "Console")]


def test_status_page(world, tmp_path):
    app = start(tmp_path)
    page = run(app.host.render_page("rnstools", "/"))
    assert page["refresh_seconds"] == 5
    rows = table_rows(page, "Interface")
    assert rows[0][:3] == ["RNode XIAO ESP32S3", "RNodeInterface", "up"] and rows[1][2] == "DOWN"
    radio = [c for c in page["children"] if c["type"] == "table" and c["columns"][1] == "Frequency"][0]["rows"][0]
    assert radio[1] == "869.4625 MHz" and radio[2] == "125 kHz" and radio[3] == "SF9 / CR5" and radio[4] == "22 dBm"
    assert "1 of 2" in texts(page) and "1 h 2 min" in texts(page)


def test_status_page_without_reticulum_shows_a_message(world, tmp_path):
    app = start(tmp_path)
    world.running = False
    page = run(app.host.render_page("rnstools", "/"))
    assert "not running" in texts(page)


def test_paths_page_and_actions(world, tmp_path):
    app = start(tmp_path)
    g = shorten(app)
    page = run(app.host.render_page("rnstools", "/paths"))
    assert [r[1] for r in table_rows(page, "Destination")] == [1, 3]
    out = run(app.host.run_action("rnstools", "paths.run", {"hash": PATH_HASH, "op": "info"}))
    assert "path known, 3 hops" in texts(out["page"])
    out = run(app.host.run_action("rnstools", "paths.run", {"hash": "f" * 32, "op": "info"}))
    assert "no path known" in texts(out["page"])
    out = run(app.host.run_action("rnstools", "paths.run", {"hash": "f" * 32, "op": "request"}))
    assert world.requested == [bytes.fromhex("f" * 32)] and "Path requested" in texts(out["page"])
    g["PATH_REQUEST_SPACING"] = 60.0                                  # a second request right away is refused
    out = run(app.host.run_action("rnstools", "paths.run", {"hash": "f" * 32, "op": "request"}))
    assert len(world.requested) == 1 and "Please wait" in texts(out["page"])
    out = run(app.host.run_action("rnstools", "paths.run", {"hash": PATH_HASH, "op": "drop"}))
    assert "Dropped" in texts(out["page"]) and bytes.fromhex(PATH_HASH) not in world.paths
    out = run(app.host.run_action("rnstools", "paths.run", {"hash": "nope", "op": "info"}))
    assert "not a valid destination hash" in texts(out["page"])


# -- probe -------------------------------------------------------------------------------------------------
async def _wait_done(app) -> dict:
    g = module_globals(app)
    for _ in range(200):
        if g["_state"].job.state != "running":
            break
        await asyncio.sleep(0.05)
    return await app.host.render_page("rnstools", "/probe")


def test_probe_run_sends_limited_small_packets(world, tmp_path):
    async def go():
        app = start(tmp_path)
        shorten(app)
        out = await app.host.run_action("rnstools", "probe.start",
                                        {"hash": PROBE_HASH, "aspect": "rnstransport.probe", "count": 50, "size": 9999})
        assert "Started 3 probe(s) of 64 bytes" in texts(out["page"])          # clamped to the limits
        page = await _wait_done(app)
        rows = table_rows(page, "#")
        assert len(rows) == 3 and all(r[1] == "reply" for r in rows) and rows[0][2] == "250 ms"
        assert rows[0][4] == "-95 dBm" and rows[0][5] == "8 dB"                          # 7.5 dB, rounded
        assert world.sent_sizes == [64, 64, 64]
        assert "refresh_seconds" not in page                             # a finished run stops reloading
        assert app.store.kv_get("rnstools", "history")[-1][1].startswith("3 of 3 replies")
    run(go())


def test_probe_cooldown_and_single_run(world, tmp_path):
    async def go():
        app = start(tmp_path)
        g = shorten(app)
        g["RUN_COOLDOWN"] = 60.0
        await app.host.run_action("rnstools", "probe.start", {"hash": PROBE_HASH, "count": 1})
        busy = await app.host.run_action("rnstools", "probe.start", {"hash": PROBE_HASH, "count": 1})
        assert "already in progress" in texts(busy["page"])
        await _wait_done(app)
        again = await app.host.run_action("rnstools", "probe.start", {"hash": PROBE_HASH, "count": 1})
        assert "Please wait" in texts(again["page"]) and len(world.sent_sizes) == 1
    run(go())


def test_probe_timeout_without_reply(world, tmp_path):
    async def go():
        app = start(tmp_path)
        shorten(app)
        world.reply = False
        await app.host.run_action("rnstools", "probe.start", {"hash": PROBE_HASH, "count": 1})
        page = await _wait_done(app)
        assert table_rows(page, "#")[0][1].startswith("no reply within")
    run(go())


def test_probe_errors_stop_the_run(world, tmp_path):
    async def go():
        app = start(tmp_path)
        shorten(app)
        world.paths.pop(bytes.fromhex(PROBE_HASH))                      # no path and none arrives
        await app.host.run_action("rnstools", "probe.start", {"hash": PROBE_HASH, "count": 3})
        page = await _wait_done(app)
        assert len(table_rows(page, "#")) == 1 and "no path" in texts(page)
        assert world.sent_sizes == []
        world.paths[bytes.fromhex(PROBE_HASH)] = {"hops": 1, "via": b"\x03" * 16, "interface": "x"}
        world.identity_known = False
        await app.host.run_action("rnstools", "probe.start", {"hash": PROBE_HASH, "count": 1})
        assert "identity" in texts(await _wait_done(app))
        out = await app.host.run_action("rnstools", "probe.start", {"hash": "short"})
        assert "not a valid destination hash" in texts(out["page"])
        out = await app.host.run_action("rnstools", "probe.start", {"hash": PROBE_HASH, "aspect": "bad aspect"})
        assert "aspect must look like" in texts(out["page"])
    run(go())


def test_probe_hash_must_match_aspect(world, tmp_path):
    async def go():
        app = start(tmp_path)
        shorten(app)
        world.known.add(bytes.fromhex("9" * 32)); world.paths[bytes.fromhex("9" * 32)] = {
            "hops": 1, "via": b"\x04" * 16, "interface": "x"}
        await app.host.run_action("rnstools", "probe.start", {"hash": "9" * 32, "count": 1})
        assert "does not belong to the aspect" in texts(await _wait_done(app))
    run(go())


def test_cancel_and_disable_stop_a_run(world, tmp_path):
    async def go():
        app = start(tmp_path)
        g = shorten(app)
        g["PROBE_SPACING"] = 30.0
        await app.host.run_action("rnstools", "probe.start", {"hash": PROBE_HASH, "count": 3})
        await asyncio.sleep(0.2)                                         # first probe done, waiting for the next
        out = await app.host.run_action("rnstools", "probe.cancel", {})
        assert "Cancelling" in texts(out["page"])
        await _wait_done(app)
        assert g["_state"].job.state == "cancelled" and len(world.sent_sizes) == 1
        g["RUN_COOLDOWN"] = 0.0
        await app.host.run_action("rnstools", "probe.start", {"hash": PROBE_HASH, "count": 3})
        await asyncio.sleep(0.2)
        app.host.disable("rnstools")                                     # on_stop ends the run
        await asyncio.sleep(0.2)
        assert g["_state"].job.state == "cancelled"
    run(go())


def test_probe_check_keeps_the_ping_behaviour(world, tmp_path):
    app = start(tmp_path)
    shorten(app)
    out = run(app.host.run_action("rnstools", "probe.check", {"hash": KNOWN_PEER}))
    assert f"{KNOWN_PEER}: path known, 2 hops" in texts(out["page"])
    out = run(app.host.run_action("rnstools", "probe.check", {"hash": "a" * 32}))
    assert "no path yet, path requested" in texts(out["page"])
    assert app.store.kv_get("rnstools", "history")[0] == [KNOWN_PEER, "path known, 2 hops"]


# -- HTTP routes --------------------------------------------------------------------------------------------
def test_routes_are_compatible_with_ping(world, tmp_path):
    app = start(tmp_path)
    ctx, fn, params = app.host.find_route("rnstools", "GET", "/" + KNOWN_PEER)
    assert run(fn(ctx, SimpleNamespace(params=params, query={}))) == {"hash": KNOWN_PEER, "has_path": True, "hops": 2}
    ctx, fn, params = app.host.find_route("rnstools", "GET", "/short")
    assert run(fn(ctx, SimpleNamespace(params=params, query={}))) == (400, {"error": "invalid_hash"})
    assert app.host.find_route("rnstools", "GET", "/a/b/c") is None


def test_status_and_paths_routes(world, tmp_path):
    app = start(tmp_path)
    ctx, fn, params = app.host.find_route("rnstools", "GET", "/status")      # not swallowed by /{hash}
    assert run(fn(ctx, SimpleNamespace(params=params, query={})))["transport_id"] == "0a" * 16
    ctx, fn, params = app.host.find_route("rnstools", "GET", "/paths")
    assert len(run(fn(ctx, SimpleNamespace(params=params, query={})))["paths"]) == 2
    assert len(run(fn(ctx, SimpleNamespace(params=params, query={"max_hops": "1"})))["paths"]) == 1
    assert run(fn(ctx, SimpleNamespace(params=params, query={"max_hops": "x"}))) == (400, {"error": "invalid_max_hops"})
    world.running = False
    ctx, fn, params = app.host.find_route("rnstools", "GET", "/status")
    status, body = run(fn(ctx, SimpleNamespace(params=params, query={})))
    assert status == 503 and body["error"] == "no_instance"


# -- console -----------------------------------------------------------------------------------------------
def console(app, line: str) -> str:
    """Run a command on the Console page and return everything it shows, one line per element.

    Headings, key/value pairs ("Label: value") and plain lines are joined; the intro text and the echoed command
    line are left out, so the tests only see the answer."""
    out = run(app.host.run_action("rnstools", "console.run", {"line": line}))
    lines: list[str] = []
    for node in out["page"]["children"]:
        if node["type"] == "heading" and node["text"] != "Console":
            lines.append(node["text"])
        elif node["type"] == "keyvalue":
            lines += [f"{i['key']}: {i['value']}" for i in node["items"]]
        elif node["type"] == "bullets":
            lines += node["items"]
    return "\n".join(lines)


def test_console_rnstatus(world, tmp_path):
    app = start(tmp_path)
    text = console(app, "rnstatus -t")
    assert "RNodeInterface[RNode XIAO ESP32S3]" in text and "869.4625 MHz" in text and "SF9 CR5" in text
    assert "Status: Down" in text and "Transport: on, id " + "0a" * 16 in text and "Uptime: 1 h 2 min" in text
    only_dp = console(app, "rnstatus DP")
    assert "TCPClientInterface[DP]" in only_dp and "RNode" not in only_dp
    assert "No interface matches 'zzz'" in console(app, "rnstatus zzz")
    first = console(app, "rnstatus -s traffic").splitlines()[0]
    assert "RNode" in first                               # largest traffic first
    assert "TCPClient" in console(app, "rnstatus -s traffic -r").splitlines()[0]
    assert '"interfaces"' in console(app, "rnstatus -j") and "bytes" not in console(app, "rnstatus -j")


def test_console_rnpath(world, tmp_path):
    app = start(tmp_path)
    g = shorten(app)
    table = console(app, "rnpath -t")
    assert f"{PROBE_HASH} is 1 hop away via" in table and f"{PATH_HASH} is 3 hops away" in table
    assert table.index(PROBE_HASH) < table.index(PATH_HASH) and "2 paths" in table
    near = console(app, "rnpath -t -m 2")
    assert PROBE_HASH in near and PATH_HASH not in near
    assert f"{PATH_HASH} is 3 hops away" in console(app, f"rnpath {PATH_HASH}")
    assert world.requested == []
    text = console(app, "rnpath " + "f" * 32)
    assert "no path known" in text and "Path requested" in text and world.requested == [bytes.fromhex("f" * 32)]
    g["PATH_REQUEST_SPACING"] = 60.0                      # the console shares the limit with the Paths page
    assert "Please wait" in console(app, "rnpath " + "a" * 32) and len(world.requested) == 1
    assert "Dropped the path" in console(app, f"rnpath -d {PATH_HASH}") and bytes.fromhex(PATH_HASH) not in world.paths
    assert "The path table is empty." in console(app, "rnpath -t -m 0")


def test_console_help_and_refusals(world, tmp_path):
    app = start(tmp_path)
    assert "rnstatus [-a]" in console(app, "rnstatus -?") and "rnpath [-t]" in console(app, "rnpath --help")
    assert "Commands" in console(app, "help") and "rnpath" in console(app, "")
    for line in ("ls -l", "rm -rf /", "python -c 'print(1)'", "rnstatus; ls", "rnstatus -z", "rnstatus -s bogus",
                 "rnpath not-a-hash", "rnpath -d xyz", "x" * 300, "rnstatus 'unterminated"):
        text = console(app, line)
        assert text and "RNodeInterface" not in text, line   # always a message, never output of another command
    assert "Unknown command" in console(app, "ls -l") and "too long" in console(app, "x" * 300)
    assert "not a valid destination hash" in console(app, "rnpath not-a-hash")
    assert world.requested == []                            # nothing reached the radio


def test_console_without_reticulum_shows_a_message(world, tmp_path):
    world.running = False
    app = start(tmp_path)
    assert console(app, "rnstatus") and "RNodeInterface" not in console(app, "rnstatus")


def test_console_totals_count_real_interfaces_only(world, tmp_path):
    """Reticulum's own totals stay at 0 without transport; the console adds up the real interfaces and skips the
    local shared-instance interface, whose bytes are the same bytes again."""
    world.stats["interfaces"].append({"name": "Shared Instance[rns/default]", "short_name": "Reticulum",
                                      "type": "LocalServerInterface", "status": True, "mode": 1, "bitrate": 1e9,
                                      "rxb": 9999, "txb": 9999})
    world.stats["rxb"] = world.stats["txb"] = 0
    world.stats["transport_id"] = None                                   # transport off, the normal client case
    app = start(tmp_path)
    text = console(app, "rnstatus -t")
    assert "Transport: off" in text
    assert "Sent: 1.2 kB" in text and "Received: 2.5 kB" in text        # 1000 + 200 and 2000 + 500, no 9999
    page = run(app.host.render_page("rnstools", "/"))
    assert "2.5 kB / 1.2 kB" in texts(page)                              # the Status page agrees


def test_console_rnid(world, tmp_path):
    app = start(tmp_path)
    known = console(app, f"rnid {PATH_HASH}")
    assert "Is a: destination" in known and f"Identity hash: {IDENTITY_HASH.hex()}" in known
    assert "Is a: identity" in console(app, f"rnid {IDENTITY_HASH.hex()}")
    assert "no identity known" in console(app, "rnid " + "f" * 32)
    assert '"known": true' in console(app, f"rnid -j {PATH_HASH}")
    assert "rnid [-j] hash" in console(app, "rnid") and "Read only" in console(app, "rnid -?")
    assert "not a valid destination hash" in console(app, "rnid zzz")
