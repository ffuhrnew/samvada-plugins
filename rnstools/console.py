"""Console: `rnstatus`, `rnpath` and `rnid` command lines, answered from the adapter.

What:  a tiny command interpreter for the Console page of the rnstools plugin.
Why:   people know these three Reticulum tools by heart and want the same questions answered inside samvada,
       without a terminal on the machine. The real programs cannot be used: they would have to attach to the shared
       instance from outside, which needs the instance's RPC key and read access to its storage.
How:   the line is split into words (shlex, so quotes work), the first word must be one of a FIXED list of commands,
       and the options are parsed by argparse. The answer is built only from data the adapter already provides.
Safety: this is NOT a shell. It never runs Python, never starts a program and never touches a file. Plugins run inside
       the core process, so keeping the command list closed is what makes the page safe to offer. Everything that
       is not on the list (rnsh, rnx, rncp, ...) is refused with a message.

The module keeps no state and does not import Reticulum. The plugin hands in everything it needs: the adapter, the
hash parser, the formatting helpers and a rate-limited `request_path` callback (path requests use radio airtime, so
the limit lives in one place in plugin.py and is shared with the Paths page).
"""
from __future__ import annotations

import argparse
import json
import shlex
from dataclasses import dataclass, field
from typing import Any, Callable

MAX_LINE = 200          # characters accepted per command line; longer input is refused before it is parsed
MAX_LINES = 300         # lines of plain output kept for the page (a path table can be long)

# `rnstatus -s KEY`: the interface field each key sorts by. "traffic" is the sum rx + tx and is handled separately.
SORT_KEYS = {
    "rate": "bitrate", "traffic": None, "rx": "rxb", "tx": "txb", "rxs": "rxs", "txs": "txs",
    "announces": "announce_queue", "held": "held_announces",
}

# Interface types that only connect local programs to the shared instance. They are left out of traffic totals:
# their bytes are the same bytes that already appear on the real interfaces, so counting them would double the sum.
LOCAL_TYPES = ("LocalServerInterface", "LocalClientInterface")

HELP = {
    "": [
        "Commands (a small look-alike of the Reticulum tools, answered from the running instance):",
        "  rnstatus [options] [filter]     interfaces, traffic and radio values",
        "  rnpath [options] [hash]         the path table, look up, request or drop one path",
        "  rnid <hash>                     which identity is behind an address (read only)",
        "  help [command]                  this text",
        "Type `rnstatus -?`, `rnpath -?` or `rnid -?` for the options. No other command and no shell is available.",
        "Probing has its own page (Probe) because it sends several packets.",
    ],
    "rnstatus": [
        "rnstatus [-a] [-t] [-s KEY] [-r] [-j] [filter]",
        "  -a, --all       also show hidden interfaces (all interfaces are shown anyway)",
        "  -t, --totals    add the traffic totals, the transport state and the uptime",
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
    "rnid": [
        "rnid [-j] hash",
        "  hash            32 hex characters: an LXMF address, a node hash or an identity hash.",
        "                  Shows the identity behind it, if Reticulum has learned it from an announce.",
        "  -j, --json      print the answer as JSON",
        "  -?, -h, --help  this text",
        "Read only: this console never creates, imports, encrypts or signs anything.",
    ],
}


class UsageError(Exception):
    """A command line the console cannot use; the message is shown to the user as the answer."""


@dataclass
class Section:
    """A titled list of "label: value" pairs; the page shows it as a heading plus a key/value list."""
    title: str
    items: list[tuple[str, str]] = field(default_factory=list)


@dataclass
class Output:
    """What a command answers. `sections` are structured blocks, `lines` plain text (tables, JSON, help).

    Why two shapes: label/value data (an interface, an identity) reads best as an aligned list, while a path table
    or JSON is just lines. The page shows the sections first, then the lines.
    """
    sections: list[Section] = field(default_factory=list)
    lines: list[str] = field(default_factory=list)


class _Parser(argparse.ArgumentParser):
    """argparse that raises instead of printing and exiting, so a typo can never end the core process."""

    def error(self, message: str):
        raise UsageError(message)

    def exit(self, status: int = 0, message: str | None = None):
        raise UsageError(message or "invalid command line")


def _parser(prog: str) -> _Parser:
    # add_help=False because argparse only knows -h/--help; real Reticulum tools also accept `-?`, so the flag is
    # declared by hand. allow_abbrev=False keeps `--s` from silently meaning something.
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


def _id_parser() -> _Parser:
    p = _parser("rnid")
    p.add_argument("-j", "--json", action="store_true")
    p.add_argument("hash", nargs="?")
    return p


def _hops(n: Any) -> str:
    return "unknown distance" if n is None else f"{n} hop{'' if n == 1 else 's'}"


# -- rnstatus ----------------------------------------------------------------------------------------------
def _sort_interfaces(interfaces: list[dict[str, Any]], key: str | None, reverse: bool) -> list[dict[str, Any]]:
    """Largest value first (what you usually look for); `-r` flips it. No key keeps Reticulum's own order."""
    if key is None:
        return interfaces
    if key == "traffic":
        def value(i: dict[str, Any]) -> float:
            return (i.get("rxb") or 0) + (i.get("txb") or 0)
    else:
        field_name = SORT_KEYS[key]

        def value(i: dict[str, Any]) -> float:
            return i.get(field_name) or 0
    return sorted(interfaces, key=value, reverse=not reverse)


def _interface_section(i: dict[str, Any], fmt: Any) -> Section:
    """One interface as label/value pairs. Radio rows appear only when the interface reported radio values."""
    items: list[tuple[str, str]] = [("Status", "Up" if i["online"] else "Down"), ("Mode", str(i["mode"]))]
    if i.get("clients") is not None:
        items.append(("Clients", str(i["clients"])))
    if i.get("peers") is not None:
        items.append(("Peers", str(i["peers"])))
    items.append(("Rate", fmt.rate(i["bitrate"])))
    r = i.get("radio")
    if r:
        if r.get("frequency") is not None:
            items.append(("Radio", f"{r['frequency'] / 1e6:.4f} MHz, {(r.get('bandwidth') or 0) / 1000:.0f} kHz, "
                                   f"SF{r.get('sf')} CR{r.get('cr')}, {fmt.dbm(r.get('txpower'))}"))
        items += [
            ("Noise", f"{fmt.dbm(r.get('noise_floor'))} floor, {fmt.dbm(r.get('interference'))} interference"),
            ("Signal", f"{fmt.dbm(r.get('rssi'))} RSSI, {fmt.dbm(r.get('snr'), 'dB')} SNR (last packet)"),
            ("Airtime", f"{fmt.percent(r.get('airtime_short'))} (15 s), {fmt.percent(r.get('airtime_long'))} (1 h)"),
            ("Channel load", f"{fmt.percent(r.get('channel_load_short'))} (15 s), "
                             f"{fmt.percent(r.get('channel_load_long'))} (1 h)"),
        ]
    # rxs/txs are bits per second already (Reticulum's own unit), so they go straight into the rate formatter.
    items.append(("Sent", f"{fmt.bytes(i['txb'])}   {fmt.rate(i['txs'] or 0)}"))
    items.append(("Received", f"{fmt.bytes(i['rxb'])}   {fmt.rate(i['rxs'] or 0)}"))
    if i.get("announce_queue") is not None:
        items.append(("Announces", f"{i['announce_queue']} queued, {i.get('held_announces') or 0} held"))
    return Section(i["name"] or i["short_name"] or "interface", items)


def _rnstatus(argv: list[str], adapter: Any, fmt: Any) -> Output:
    args = _status_parser().parse_args(argv)
    if args.help:
        return Output(lines=HELP["rnstatus"])
    stats = adapter.interface_stats()
    interfaces = stats["interfaces"]
    if args.filter:
        interfaces = [i for i in interfaces if args.filter.lower() in (i["name"] or "").lower()]
    interfaces = _sort_interfaces(interfaces, args.sort, args.reverse)
    if args.json:
        return Output(lines=json.dumps({**stats, "interfaces": interfaces}, indent=2, default=str).splitlines())
    if not interfaces:
        return Output(lines=["No interface matches" + (f" '{args.filter}'." if args.filter else ".")])
    out = Output(sections=[_interface_section(i, fmt) for i in interfaces])
    if args.totals:
        # Reticulum's own rxb/txb only count the transport instance. This instance does not forward traffic for
        # others, so they stay at zero while the radio is busy. The adapter's total_* values add up the real
        # interfaces instead, which is what the lines above show.
        transport = ("on, id " + stats["transport_id"]) if stats["transport_id"] else \
            "off (this instance does not forward traffic for others)"
        out.sections.append(Section("Totals", [
            ("Transport", transport),
            ("Uptime", fmt.duration(stats["uptime"])),
            ("Sent", fmt.bytes(stats["total_txb"])),
            ("Received", fmt.bytes(stats["total_rxb"])),
        ]))
    return out


# -- rnpath ------------------------------------------------------------------------------------------------
def _rnpath(argv: list[str], adapter: Any, parse_hash: Callable[[Any], bytes], fmt: Any,
            request_path: Callable[[Any, bytes], str]) -> Output:
    args = _path_parser().parse_args(argv)
    # `rnpath` without any action prints the help, like the real tool does.
    if args.help or not (args.table or args.hash or args.drop):
        return Output(lines=HELP["rnpath"])
    if args.drop:
        destination = parse_hash(args.drop)
        return Output(lines=[f"Dropped the path to {destination.hex()}." if adapter.drop_path(destination)
                             else f"There was no path to {destination.hex()}."])
    if args.hash:
        destination = parse_hash(args.hash)
        info = adapter.path_info(destination)
        if info["has_path"]:
            return Output(lines=[f"{info['hash']} is {_hops(info['hops'])} away via {info['next_hop'] or '-'} "
                                 f"on {info['interface'] or '-'}"])
        # No path yet: ask the network, but only through the shared, rate-limited callback.
        return Output(lines=[f"{info['hash']}: no path known.", request_path(adapter, destination)])
    rows = adapter.paths(args.max_hops)
    if args.json:
        return Output(lines=json.dumps(rows, indent=2, default=str).splitlines())
    if not rows:
        return Output(lines=["The path table is empty."])
    lines = [f"{r['hash']} is {_hops(r['hops'])} away via {r['via'] or '-'} on {r['interface'] or '-'}, "
             f"expires in {fmt.expires(r['expires'])}" for r in rows]
    return Output(lines=lines + ["", f"{len(rows)} path{'' if len(rows) == 1 else 's'}"])


# -- rnid --------------------------------------------------------------------------------------------------
def _rnid(argv: list[str], adapter: Any, parse_hash: Callable[[Any], bytes]) -> Output:
    args = _id_parser().parse_args(argv)
    if args.help or not args.hash:
        return Output(lines=HELP["rnid"])
    info = adapter.identity_info(parse_hash(args.hash))
    if args.json:
        return Output(lines=json.dumps(info, indent=2, default=str).splitlines())
    if not info["known"]:
        return Output(lines=[f"{info['hash']}: no identity known. Reticulum learns an identity from an announce "
                             "of that destination; try `rnpath " + info["hash"] + "` to ask for one."])
    return Output(sections=[Section(info["hash"], [
        ("Is a", info["kind"]),
        ("Identity hash", info["identity_hash"]),
    ])])


# -- entry point -------------------------------------------------------------------------------------------
def execute(line: str, *, adapter: Any, parse_hash: Callable[[Any], bytes], fmt: Any,
            request_path: Callable[[Any, bytes], str]) -> Output:
    """Run one command line. Raises UsageError for lines it cannot use (the caller shows the message)."""
    line = (line or "").strip()
    if not line:
        return Output(lines=HELP[""])
    if len(line) > MAX_LINE:
        raise UsageError(f"The line is too long (more than {MAX_LINE} characters).")
    try:
        words = shlex.split(line)
    except ValueError as exc:                      # e.g. an unterminated quote
        raise UsageError(f"Cannot read the line: {exc}") from None
    command, argv = words[0], words[1:]
    # The closed command list. Every branch below only reads data (or asks for a path through the shared limit).
    if command == "help":
        out = Output(lines=HELP.get(argv[0], HELP[""]) if argv else HELP[""])
    elif command == "rnstatus":
        out = _rnstatus(argv, adapter, fmt)
    elif command == "rnpath":
        out = _rnpath(argv, adapter, parse_hash, fmt, request_path)
    elif command == "rnid":
        out = _rnid(argv, adapter, parse_hash)
    else:
        raise UsageError(f"Unknown command '{command[:40]}'. Available: rnstatus, rnpath, rnid, help.")
    if len(out.lines) > MAX_LINES:
        out.lines = out.lines[:MAX_LINES] + ["... (output cut)"]
    return out
