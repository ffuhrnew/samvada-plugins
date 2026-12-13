"""Console: `rnstatus` and `rnpath` command lines, answered from the adapter.

This is NOT a shell and it never runs Python or starts a program. The line is split into words, matched against a
fixed list of commands and options, and answered from data the adapter already provides. Anything else is refused
with a message. That keeps the page safe even though plugins run inside the core process.

The module has no state and does not touch Reticulum itself: the plugin hands in the adapter, the hash parser, the
formatting helpers and a rate-limited `request_path` callback (path requests use radio airtime).
"""
from __future__ import annotations

import argparse
import json
import shlex
from typing import Any, Callable

MAX_LINE = 200          # characters accepted per command line
MAX_LINES = 300         # lines of output kept for the page

SORT_KEYS = {
    "rate": "bitrate", "traffic": None, "rx": "rxb", "tx": "txb", "rxs": "rxs", "txs": "txs",
    "announces": "announce_queue", "held": "held_announces",
}

HELP = {
    "": [
        "Commands (a small look-alike of the Reticulum tools, answered from the running instance):",
        "  rnstatus [options] [filter]     interfaces, traffic and radio values",
        "  rnpath [options] [hash]         the path table, look up, request or drop one path",
        "  help [command]                  this text",
        "Type `rnstatus -?` or `rnpath -?` for the options. No other command and no shell is available.",
        "Probing has its own page (Probe) because it sends several packets.",
    ],
    "rnstatus": [
        "rnstatus [-a] [-t] [-s KEY] [-r] [-j] [filter]",
        "  -a, --all       also show hidden interfaces (all interfaces are shown anyway)",
        "  -t, --totals    add the traffic totals and the transport uptime",
        "  -s, --sort KEY  sort by one of: " + ", ".join(SORT_KEYS) + " (largest first)",
        "  -r, --reverse   reverse the sort order",
        "  -j, --json      print the statistics as JSON",
        "  filter          only interfaces whose name contains this text",
        "  -?, -h, --help  this text",
    ],
    "rnpath": [
        "rnpath [-t] [-m HOPS] [-j] [hash]  |  rnpath -d hash",
        "  -t, --table     list all known paths, nearest first",
        "  -m, --max HOPS  with -t: only paths of at most this many hops",
        "  -j, --json      with -t: print the table as JSON",
        "  hash            32 hex characters: show the path; if there is none, ask the network for one",
        "                  (at most one request every few seconds, the answer arrives as an announce)",
        "  -d, --drop hash forget the stored path to one destination",
        "  -?, -h, --help  this text",
    ],
}


class UsageError(Exception):
    """A command line the console cannot use; the message is shown to the user."""


class _Parser(argparse.ArgumentParser):
    def error(self, message: str):          # argparse would print and exit the whole process
        raise UsageError(message)

    def exit(self, status: int = 0, message: str | None = None):
        raise UsageError(message or "invalid command line")


def _parser(prog: str) -> _Parser:
    p = _Parser(prog=prog, add_help=False, allow_abbrev=False)
    p.add_argument("-?", "-h", "--help", dest="help", action="store_true")
    return p


def _status_parser() -> _Parser:
    p = _parser("rnstatus")
    p.add_argument("-a", "--all", action="store_true")
    p.add_argument("-t", "--totals", action="store_true")
    p.add_argument("-s", "--sort", choices=list(SORT_KEYS))
    p.add_argument("-r", "--reverse", action="store_true")
    p.add_argument("-j", "--json", action="store_true")
    p.add_argument("filter", nargs="?")
    return p


def _path_parser() -> _Parser:
    p = _parser("rnpath")
    p.add_argument("-t", "--table", action="store_true")
    p.add_argument("-m", "--max", type=int, dest="max_hops")
    p.add_argument("-j", "--json", action="store_true")
    p.add_argument("-d", "--drop", metavar="HASH")
    p.add_argument("hash", nargs="?")
    return p


def _hops(n: Any) -> str:
    return "unknown distance" if n is None else f"{n} hop{'' if n == 1 else 's'}"


def _sort_interfaces(interfaces: list[dict[str, Any]], key: str | None, reverse: bool) -> list[dict[str, Any]]:
    if key is None:
        return interfaces
    if key == "traffic":
        value: Callable[[dict[str, Any]], float] = lambda i: (i.get("rxb") or 0) + (i.get("txb") or 0)
    else:
        field = SORT_KEYS[key]
        value = lambda i: i.get(field) or 0
    return sorted(interfaces, key=value, reverse=not reverse)


def _interface_lines(i: dict[str, Any], fmt: Any) -> list[str]:
    lines = [f" {i['name'] or i['short_name']}",
             f"    Status    : {'Up' if i['online'] else 'Down'}",
             f"    Mode      : {i['mode']}"]
    if i.get("clients") is not None:
        lines.append(f"    Clients   : {i['clients']}")
    if i.get("peers") is not None:
        lines.append(f"    Peers     : {i['peers']}")
    lines.append(f"    Rate      : {fmt.rate(i['bitrate'])}")
    r = i.get("radio")
    if r:
        if r.get("frequency") is not None:
            lines.append(f"    Radio     : {r['frequency'] / 1e6:.4f} MHz, {(r.get('bandwidth') or 0) / 1000:.0f} kHz, "
                         f"SF{r.get('sf')} CR{r.get('cr')}, {fmt.dbm(r.get('txpower'))}")
        lines.append(f"    Noise     : {fmt.dbm(r.get('noise_floor'))} floor, {fmt.dbm(r.get('interference'))} interference")
        lines.append(f"    Signal    : {fmt.dbm(r.get('rssi'))} RSSI, {fmt.dbm(r.get('snr'), 'dB')} SNR")
        lines.append(f"    Airtime   : {fmt.percent(r.get('airtime_short'))} (15 s), {fmt.percent(r.get('airtime_long'))} (1 h)")
        lines.append(f"    Channel   : {fmt.percent(r.get('channel_load_short'))} (15 s), "
                     f"{fmt.percent(r.get('channel_load_long'))} (1 h)")
    lines.append(f"    Traffic   : ↑ {fmt.bytes(i['txb'])}  {fmt.rate(i['txs'])}")
    lines.append(f"                ↓ {fmt.bytes(i['rxb'])}  {fmt.rate(i['rxs'])}")
    if i.get("announce_queue") is not None:
        lines.append(f"    Announces : {i['announce_queue']} queued, {i.get('held_announces') or 0} held")
    return lines


def _rnstatus(argv: list[str], adapter: Any, fmt: Any) -> list[str]:
    args = _status_parser().parse_args(argv)
    if args.help:
        return HELP["rnstatus"]
    stats = adapter.interface_stats()
    interfaces = stats["interfaces"]
    if args.filter:
        interfaces = [i for i in interfaces if args.filter.lower() in (i["name"] or "").lower()]
    interfaces = _sort_interfaces(interfaces, args.sort, args.reverse)
    if args.json:
        return json.dumps({**stats, "interfaces": interfaces}, indent=2, default=str).splitlines()
    if not interfaces:
        return ["No interface matches" + (f" '{args.filter}'." if args.filter else ".")]
    lines: list[str] = []
    for i in interfaces:
        lines += _interface_lines(i, fmt) + [""]
    if args.totals:
        lines += [f" Transport ID : {stats['transport_id'] or '-'}",
                  f" Uptime       : {fmt.duration(stats['uptime'])}",
                  f" Total        : ↑ {fmt.bytes(stats['txb'])}  ↓ {fmt.bytes(stats['rxb'])}"]
    return lines


def _rnpath(argv: list[str], adapter: Any, parse_hash: Callable[[Any], bytes], fmt: Any,
            request_path: Callable[[Any, bytes], str]) -> list[str]:
    args = _path_parser().parse_args(argv)
    if args.help or not (args.table or args.hash or args.drop):
        return HELP["rnpath"]
    if args.drop:
        destination = parse_hash(args.drop)
        return [f"Dropped the path to {destination.hex()}." if adapter.drop_path(destination)
                else f"There was no path to {destination.hex()}."]
    if args.hash:
        destination = parse_hash(args.hash)
        info = adapter.path_info(destination)
        if info["has_path"]:
            return [f"{info['hash']} is {_hops(info['hops'])} away via {info['next_hop'] or '-'} "
                    f"on {info['interface'] or '-'}"]
        return [f"{info['hash']}: no path known.", request_path(adapter, destination)]
    rows = adapter.paths(args.max_hops)
    if args.json:
        return json.dumps(rows, indent=2, default=str).splitlines()
    if not rows:
        return ["The path table is empty."]
    lines = [f"{r['hash']} is {_hops(r['hops'])} away via {r['via'] or '-'} on {r['interface'] or '-'}, "
             f"expires in {fmt.expires(r['expires'])}" for r in rows]
    return lines + ["", f"{len(rows)} path{'' if len(rows) == 1 else 's'}"]


def execute(line: str, *, adapter: Any, parse_hash: Callable[[Any], bytes], fmt: Any,
            request_path: Callable[[Any, bytes], str]) -> list[str]:
    """Run one command line and return its output lines. Raises UsageError for lines it cannot use."""
    line = (line or "").strip()
    if not line:
        return HELP[""]
    if len(line) > MAX_LINE:
        raise UsageError(f"The line is too long (more than {MAX_LINE} characters).")
    try:
        words = shlex.split(line)
    except ValueError as exc:
        raise UsageError(f"Cannot read the line: {exc}") from None
    command, argv = words[0], words[1:]
    if command == "help":
        return HELP.get(argv[0], HELP[""]) if argv else HELP[""]
    if command == "rnstatus":
        out = _rnstatus(argv, adapter, fmt)
    elif command == "rnpath":
        out = _rnpath(argv, adapter, parse_hash, fmt, request_path)
    else:
        raise UsageError(f"Unknown command '{command[:40]}'. Available: rnstatus, rnpath, help.")
    return out[:MAX_LINES] + (["... (output cut)"] if len(out) > MAX_LINES else [])
