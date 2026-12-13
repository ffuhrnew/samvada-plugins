"""rnstools: Reticulum diagnostics for samvada, one page per tool.

  Status  (rnstatus)  interfaces, traffic and, for radios, frequency, airtime, channel load and noise
  Paths   (rnpath)    the path table, look up, request or drop one path
  Probe   (rnprobe)   a few small probe packets with round-trip time; the old `ping` path check lives here too
  Console             `rnstatus` and `rnpath` command lines (a fixed list of commands, no shell, no code)

Design rules:
- Everything is async and never blocks the core's event loop (plugin handlers run on it).
- Reticulum is only reached through `rns_adapter.RnsAdapter`; this file holds pages, limits and state.
- Probes and path requests use radio airtime, so they are limited: see the constants below.
- `GET /{hash}` keeps the answer of the bundled `ping` plugin, so existing callers keep working.
"""
from __future__ import annotations

import asyncio
import importlib.util
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from samvada import ui
from samvada.plugin import Plugin


def _load_sibling(filename: str, module_name: str):
    """Load a module that lies next to this file. The core loads plugin.py by path only, so a plain `import`
    would not find it (wish to the core team: put the plugin folder on the import path)."""
    spec = importlib.util.spec_from_file_location(module_name, Path(__file__).with_name(filename))
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module           # needed by @dataclass and friends inside the loaded module
    spec.loader.exec_module(module)
    return module


_adapter = _load_sibling("rns_adapter.py", "samvada_plugin_rnstools_adapter")
RnsAdapter, AdapterError = _adapter.RnsAdapter, _adapter.AdapterError
parse_hash, ASPECT_RE, PROBE_ASPECT = _adapter.parse_hash, _adapter.ASPECT_RE, _adapter.PROBE_ASPECT

_console = _load_sibling("console.py", "samvada_plugin_rnstools_console")

plugin = Plugin("rnstools")

# -- limits that protect the radio network (module level so tests can shorten them) -----------------
MAX_PROBES = 3                 # packets per run
MIN_SIZE, MAX_SIZE, DEFAULT_SIZE = 1, 64, 16     # payload bytes per probe
PROBE_SPACING = 15.0           # seconds between two probes of one run
RUN_COOLDOWN = 60.0            # seconds between the end of a run and the next start
PATH_REQUEST_SPACING = 10.0    # seconds between two path requests made by this plugin


class _Job:
    """One probe run. Lives in memory only; the summary goes to the plugin's history when the run ends.

    A plain class on purpose: the core loads plugin.py without registering the module in sys.modules, and a
    @dataclass in such a module fails at import time (it looks its own module up there)."""

    def __init__(self, destination: str, aspect: str, count: int, size: int) -> None:
        self.destination, self.aspect, self.count, self.size = destination, aspect, count, size
        self.results: list[dict[str, Any]] = []
        self.state = "running"         # running | done | cancelled | error
        self.message = ""
        self.cancel = False
        self.task: asyncio.Task | None = None


class _State:
    job: _Job | None = None
    last_run_end: float = -1e9
    last_path_request: float = -1e9
    console_line: str = ""                  # the last command line typed on the Console page
    console_answer: Any = None              # its Output (sections + lines), None until the first command


_state = _State()


# -- formatting ---------------------------------------------------------------------------------------
def _dash(value: Any, text: str) -> str:
    return "-" if value is None else text


def fmt_bytes(n: float | None) -> str:
    if n is None:
        return "-"
    for unit in ("B", "kB", "MB", "GB"):
        if abs(n) < 1000 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1000
    return "-"


def fmt_rate(bits_per_second: float | None) -> str:
    if bits_per_second is None:
        return "-"
    if bits_per_second >= 1_000_000:
        return f"{bits_per_second / 1_000_000:.2f} Mbit/s"
    if bits_per_second >= 1000:
        return f"{bits_per_second / 1000:.2f} kbit/s"
    return f"{bits_per_second:.0f} bit/s"


def fmt_duration(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    seconds = int(seconds)
    days, rest = divmod(seconds, 86400)
    hours, rest = divmod(rest, 3600)
    minutes, secs = divmod(rest, 60)
    if days:
        return f"{days} d {hours} h"
    if hours:
        return f"{hours} h {minutes} min"
    if minutes:
        return f"{minutes} min {secs} s"
    return f"{secs} s"


def fmt_expires(expires: float | None) -> str:
    if expires is None:
        return "-"
    left = expires - time.time()
    return "expired" if left <= 0 else fmt_duration(left)


def fmt_rtt(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    return f"{seconds:.3f} s" if seconds >= 1 else f"{seconds * 1000:.0f} ms"


def fmt_percent(value: Any) -> str:
    return "-" if value is None else f"{float(value):.1f} %"


def fmt_dbm(value: Any, unit: str = "dBm") -> str:
    return "-" if value is None else f"{float(value):.0f} {unit}"


def _adapter_for(ctx) -> RnsAdapter:
    return RnsAdapter(ctx.rns.lib)


def _error_page(title: str, exc: Exception) -> ui.Page:
    message = exc.message if isinstance(exc, AdapterError) else str(exc)
    return ui.Page(title, [ui.Heading(title), ui.Text(message)])


# -- Status page (rnstatus) -----------------------------------------------------------------------------
def _radio_row(i: dict[str, Any]) -> list[Any]:
    r = i["radio"]
    freq = _dash(r.get("frequency"), f"{(r.get('frequency') or 0) / 1e6:.4f} MHz")
    bw = _dash(r.get("bandwidth"), f"{(r.get('bandwidth') or 0) / 1000:.0f} kHz")
    sf_cr = _dash(r.get("sf"), f"SF{r.get('sf')} / CR{r.get('cr')}")
    return [i["short_name"] or i["name"], freq, bw, sf_cr, fmt_dbm(r.get("txpower")),
            f"{fmt_percent(r.get('airtime_short'))} / {fmt_percent(r.get('airtime_long'))}",
            f"{fmt_percent(r.get('channel_load_short'))} / {fmt_percent(r.get('channel_load_long'))}",
            fmt_dbm(r.get("noise_floor")), fmt_dbm(r.get("interference")),
            f"{fmt_dbm(r.get('rssi'))} / {fmt_dbm(r.get('snr'), 'dB')}"]


def _status_page(ctx) -> ui.Page:
    stats = _adapter_for(ctx).interface_stats()
    interfaces = stats["interfaces"]
    online = sum(1 for i in interfaces if i["online"])
    rows = [[i["short_name"] or i["name"], i["type"], "up" if i["online"] else "DOWN", i["mode"],
             fmt_rate(i["bitrate"]), fmt_bytes(i["rxb"]), fmt_bytes(i["txb"]),
             _dash(i["announce_queue"], f"{i['announce_queue']} queued")] for i in interfaces]
    nodes: list[ui.Node] = [
        ui.Heading("Reticulum status"),
        ui.KeyValue([("Transport ID", stats["transport_id"] or "-"), ("Uptime", fmt_duration(stats["uptime"])),
                     ("Interfaces up", f"{online} of {len(interfaces)}"),
                     ("Received / sent", f"{fmt_bytes(stats['total_rxb'])} / {fmt_bytes(stats['total_txb'])}"),
                     ("Current rate in / out", f"{fmt_rate(stats['rxs'])} / {fmt_rate(stats['txs'])}")]),
        ui.Table(["Interface", "Type", "State", "Mode", "Bitrate", "Received", "Sent", "Announces"], rows),
    ]
    radios = [_radio_row(i) for i in interfaces if i["radio"]]
    if radios:
        nodes += [ui.Heading("Radio"),
                  ui.Table(["Interface", "Frequency", "Bandwidth", "Spreading", "TX power",
                            "Airtime 15 s / 1 h", "Channel load 15 s / 1 h", "Noise floor", "Interference",
                            "Last RSSI / SNR"], radios)]
    return ui.Page("Status", nodes, refresh_seconds=5)


@plugin.page("/", title="Status", icon="activity")
async def status_page(ctx):
    try:
        return _status_page(ctx)
    except AdapterError as exc:
        return _error_page("Status", exc)


@plugin.route("GET", "/status")
async def api_status(ctx, request):
    try:
        return _adapter_for(ctx).interface_stats()
    except AdapterError as exc:
        return 503, {"error": exc.code, "message": exc.message}


# -- Paths page (rnpath) ------------------------------------------------------------------------------
MAX_PATH_ROWS = 100


def _paths_page(ctx, notice: str = "") -> ui.Page:
    paths = _adapter_for(ctx).paths()
    rows = [[p["hash"], p["hops"], p["via"] or "-", p["interface"] or "-", fmt_expires(p["expires"])]
            for p in paths[:MAX_PATH_ROWS]]
    nodes: list[ui.Node] = [ui.Heading("Paths")]
    if notice:
        nodes += [ui.Text(notice), ui.Divider()]
    nodes += [
        ui.Text("Look up, request or drop the path to one destination. A path request sends a small packet over "
                f"the network, so at most one is sent every {PATH_REQUEST_SPACING:.0f} seconds."),
        ui.Form(action="paths.run", submit="Run", fields=[
            ui.Field("hash", "Destination hash", help="32 hexadecimal characters"),
            ui.Field("op", "Action", kind="select", default="info",
                     options=[("info", "Show path"), ("request", "Request path"), ("drop", "Drop path")])]),
        ui.Heading(f"Known paths ({len(paths)})"),
        ui.Table(["Destination", "Hops", "Via", "Interface", "Expires in"], rows),
    ]
    if len(paths) > MAX_PATH_ROWS:
        nodes.append(ui.Text(f"Showing the {MAX_PATH_ROWS} nearest of {len(paths)} paths."))
    return ui.Page("Paths", nodes, refresh_seconds=10)


def _throttled_request(adapter: RnsAdapter, destination: bytes) -> str:
    """Send a path request unless one went out a moment ago (shared by the Paths page and the Console)."""
    wait = PATH_REQUEST_SPACING - (time.monotonic() - _state.last_path_request)
    if wait > 0:
        return f"A path request was sent a moment ago. Please wait {wait:.0f} s."
    _state.last_path_request = time.monotonic()
    adapter.request_path(destination)
    return f"Path requested for {destination.hex()}. The answer arrives as an announce."


@plugin.page("/paths", title="Paths", icon="route")
async def paths_page(ctx):
    try:
        return _paths_page(ctx)
    except AdapterError as exc:
        return _error_page("Paths", exc)


@plugin.action("paths.run")
async def paths_run(ctx, values):
    try:
        destination = parse_hash(values.get("hash"))
        adapter, op = _adapter_for(ctx), str(values.get("op") or "info")
        if op == "request":
            notice = _throttled_request(adapter, destination)
        elif op == "drop":
            notice = (f"Dropped the path to {destination.hex()}." if adapter.drop_path(destination)
                      else f"There was no path to {destination.hex()}.")
        else:
            info = adapter.path_info(destination)
            if info["has_path"]:
                notice = (f"{info['hash']}: path known, {info['hops']} hops via {info['next_hop'] or '-'} "
                          f"on {info['interface'] or '-'}.")
            else:
                notice = f"{info['hash']}: no path known."
        return _paths_page(ctx, notice)
    except AdapterError as exc:
        try:
            return _paths_page(ctx, exc.message)
        except AdapterError:
            return _error_page("Paths", exc)


@plugin.route("GET", "/paths")
async def api_paths(ctx, request):
    try:
        max_hops = request.query.get("max_hops")
        return {"paths": _adapter_for(ctx).paths(int(max_hops) if max_hops not in (None, "") else None)}
    except ValueError:
        return 400, {"error": "invalid_max_hops"}
    except AdapterError as exc:
        return 503, {"error": exc.code, "message": exc.message}


# -- Probe page (rnprobe, plus the path check of the former ping plugin) ---------------------------------
def _clamp(value: Any, low: int, high: int, default: int) -> int:
    try:
        return max(low, min(high, int(float(value))))
    except (TypeError, ValueError):
        return default


def _result_cells(n: int, r: dict[str, Any]) -> list[Any]:
    if r["state"] == "delivered":
        return [n, "reply", fmt_rtt(r.get("rtt")), r.get("hops", "-"), fmt_dbm(r.get("rssi")),
                fmt_dbm(r.get("snr"), "dB")]
    return [n, r.get("detail") or r["state"], "-", "-", "-", "-"]


def _probe_page(ctx, notice: str = "") -> ui.Page:
    job = _state.job
    running = job is not None and job.state == "running"
    nodes: list[ui.Node] = [ui.Heading("Probe")]
    if notice:
        nodes += [ui.Text(notice), ui.Divider()]
    nodes += [
        ui.Text(f"Sends up to {MAX_PROBES} small probe packets ({MIN_SIZE} to {MAX_SIZE} bytes), "
                f"{PROBE_SPACING:.0f} s apart, and measures the round trip. After a run there is a pause of "
                f"{RUN_COOLDOWN:.0f} s. The target is the hash of a probe destination ({PROBE_ASPECT}) of a node "
                "that answers probes."),
        ui.Form(action="probe.start", submit="Start probe", fields=[
            ui.Field("hash", "Destination hash", help="32 hexadecimal characters"),
            ui.Field("aspect", "Aspect", default=PROBE_ASPECT, help="normally left as it is"),
            ui.Field("count", "Probes", kind="number", default=1, help=f"1 to {MAX_PROBES}"),
            ui.Field("size", "Size in bytes", kind="number", default=DEFAULT_SIZE,
                     help=f"{MIN_SIZE} to {MAX_SIZE}")]),
        ui.Form(action="probe.check", submit="Check path only", fields=[
            ui.Field("hash", "Destination hash", help="no packet is sent unless a path has to be requested")]),
    ]
    if job:
        done = len(job.results)
        nodes += [ui.Heading(f"Run: {job.state}"),
                  ui.Progress(done / job.count if job.count else None, f"{done} of {job.count} probes"),
                  ui.Table(["#", "Result", "Round trip", "Hops", "RSSI", "SNR"],
                           [_result_cells(n, r) for n, r in enumerate(job.results, 1)])]
        if job.message:
            nodes.append(ui.Text(job.message))
        if running:
            nodes.append(ui.Button("Cancel", "probe.cancel"))
    history = ctx.kv.get("history", [])
    if history:
        nodes += [ui.Heading("History"), ui.Table(["Destination", "Result"], history[-20:])]
    return ui.Page("Probe", nodes, refresh_seconds=2 if running else 0)


@plugin.page("/probe", title="Probe", icon="radar")
async def probe_page(ctx):
    return _probe_page(ctx)


def _remember(ctx, destination: str, result: str) -> None:
    history = ctx.kv.get("history", [])
    history.append([destination, result])
    ctx.kv.set("history", history[-100:])


async def _sleep_unless_cancelled(job: _Job, seconds: float) -> None:
    end = time.monotonic() + seconds
    while time.monotonic() < end and not job.cancel:
        await asyncio.sleep(min(0.5, max(0.0, end - time.monotonic())))


async def _run_job(ctx, job: _Job) -> None:
    """Send the probes of one run one after the other; ends the run in every case (also on errors)."""
    adapter, destination = _adapter_for(ctx), bytes.fromhex(job.destination)
    try:
        for n in range(job.count):
            if n:
                await _sleep_unless_cancelled(job, PROBE_SPACING)
            if job.cancel:
                break
            try:
                result = await adapter.probe(destination, job.aspect, job.size, cancelled=lambda: job.cancel)
            except AdapterError as exc:
                # A probe that cannot even be built (no path, unknown identity) will not work a second time either.
                job.results.append({"state": exc.code, "detail": exc.message})
                job.message = exc.message
                break
            job.results.append({"state": result.state, "detail": result.detail, "rtt": result.rtt,
                                "hops": result.hops, "rssi": result.rssi, "snr": result.snr})
            if result.state == "cancelled":
                break
        job.state = "cancelled" if job.cancel else "done"
    except asyncio.CancelledError:
        job.state = "cancelled"
        raise
    except Exception as exc:                       # a plugin must never take the core down
        ctx.log.exception("probe run failed")
        job.state, job.message = "error", str(exc)
    finally:
        _state.last_run_end = time.monotonic()
        replies = [r for r in job.results if r["state"] == "delivered"]
        best = min((r["rtt"] for r in replies), default=None)
        _remember(ctx, job.destination, f"{len(replies)} of {len(job.results)} replies"
                  + (f", best {fmt_rtt(best)}" if best is not None else "") + f" ({job.state})")


@plugin.action("probe.start")
async def probe_start(ctx, values):
    try:
        destination = parse_hash(values.get("hash"))
        aspect = str(values.get("aspect") or PROBE_ASPECT).strip()
        if not ASPECT_RE.fullmatch(aspect):
            raise AdapterError("invalid_aspect", "aspect must look like app.aspect, e.g. rnstransport.probe")
    except AdapterError as exc:
        return _probe_page(ctx, exc.message)
    count = _clamp(values.get("count"), 1, MAX_PROBES, 1)
    size = _clamp(values.get("size"), MIN_SIZE, MAX_SIZE, DEFAULT_SIZE)
    if _state.job is not None and _state.job.state == "running":
        return _probe_page(ctx, "A probe run is already in progress.")
    wait = RUN_COOLDOWN - (time.monotonic() - _state.last_run_end)
    if wait > 0:
        return _probe_page(ctx, f"Please wait {wait:.0f} s before the next probe run. The limit protects the "
                                "radio network.")
    job = _Job(destination.hex(), aspect, count, size)
    job.task = asyncio.get_running_loop().create_task(_run_job(ctx, job))
    _state.job = job
    return _probe_page(ctx, f"Started {count} probe(s) of {size} bytes.")


@plugin.action("probe.cancel")
async def probe_cancel(ctx, values):
    job = _state.job
    if job is not None and job.state == "running":
        job.cancel = True
    return _probe_page(ctx, "Cancelling ...")


@plugin.action("probe.check")
async def probe_check(ctx, values):
    """The path check of the former ping plugin: is there a path, how many hops; request one if not."""
    try:
        destination = parse_hash(values.get("hash"))
    except AdapterError as exc:
        return _probe_page(ctx, exc.message)
    h = destination.hex()
    if ctx.rns.has_path(h):
        result = f"path known, {ctx.rns.hops_to(h)} hops"
    elif time.monotonic() - _state.last_path_request < PATH_REQUEST_SPACING:
        result = "no path yet, a path request was sent a moment ago"
    else:
        _state.last_path_request = time.monotonic()
        ctx.rns.request_path(h)
        result = "no path yet, path requested"
    _remember(ctx, h, result)
    return _probe_page(ctx, f"{h}: {result}")


@plugin.route("GET", "/{hash}")
async def api_check(ctx, request):
    """Same answer as the bundled ping plugin: {"hash", "has_path", "hops"}."""
    h = request.params["hash"]
    try:
        parse_hash(h)
    except AdapterError:
        return 400, {"error": "invalid_hash"}
    return {"hash": h, "has_path": ctx.rns.has_path(h), "hops": ctx.rns.hops_to(h)}


# -- Console page (rnstatus / rnpath command lines) -------------------------------------------------
_FMT = SimpleNamespace(bytes=fmt_bytes, rate=fmt_rate, duration=fmt_duration, expires=fmt_expires,
                       dbm=fmt_dbm, percent=fmt_percent)
CONSOLE_EXAMPLE = "rnstatus -t"


def _console_page(ctx) -> ui.Page:
    """The input form, plus the answer to the last command (kept in memory only, gone after a restart)."""
    nodes: list[ui.Node] = [
        ui.Heading("Console"),
        ui.Text("Type a command such as `rnstatus -t`, `rnstatus -s traffic`, `rnpath -t -m 4`, `rnpath <hash>` or "
                "`rnid <hash>`. `help` lists the commands, `rnstatus -?`, `rnpath -?` and `rnid -?` the options. "
                "This is not a shell: only these commands are understood, nothing else is run."),
        ui.Form(action="console.run", submit="Run", fields=[
            ui.Field("line", "Command", default=_state.console_line or CONSOLE_EXAMPLE)]),
    ]
    answer = _state.console_answer
    if answer is not None:
        nodes += [ui.Divider(), ui.Text(f"$ {_state.console_line}")]
        # Label/value blocks (an interface, an identity) read best as a heading with an aligned list; the
        # plain lines (path table, JSON, help) go into one list below them.
        for section in answer.sections:
            nodes += [ui.Heading(section.title), ui.KeyValue(list(section.items))]
        if answer.lines:
            nodes.append(ui.Bullets(list(answer.lines)))
    return ui.Page("Console", nodes)


@plugin.page("/console", title="Console", icon="terminal")
async def console_page(ctx):
    return _console_page(ctx)


@plugin.action("console.run")
async def console_run(ctx, values):
    """Run one command line from the form and remember its answer for the page."""
    line = str(values.get("line") or "").strip()
    _state.console_line = line[:_console.MAX_LINE]
    try:
        _state.console_answer = _console.execute(
            line, adapter=_adapter_for(ctx), parse_hash=parse_hash, fmt=_FMT, request_path=_throttled_request)
    except (_console.UsageError, AdapterError) as exc:
        # A refused or failed command is an ordinary answer: show the message where the output would be.
        message = exc.message if isinstance(exc, AdapterError) else str(exc)
        _state.console_answer = _console.Output(lines=[message])
    except SystemExit:
        # argparse is configured never to exit, but if it ever did it must not end the core process.
        _state.console_answer = _console.Output(lines=["The command line could not be read."])
    return _console_page(ctx)


@plugin.on_stop()
def stop(ctx) -> None:
    """Called when the plugin is disabled: end a running probe run so nothing keeps sending."""
    job = _state.job
    if job is not None and job.task is not None and not job.task.done():
        job.cancel = True
        job.task.cancel()
