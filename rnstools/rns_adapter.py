"""The only module of the rnstools plugin that touches Reticulum.

What: small, typed functions around the parts of the `RNS` library that rnstatus, rnpath and rnprobe use.
Why:  the plugin pages and routes never call `RNS` directly. When the core later offers a stable facade
      (ctx.rns.interfaces() / paths() / probe()) or plugins run as separate processes, only this file changes.
How:  `RnsAdapter(lib)` gets the `RNS` module (ctx.rns.lib) as a parameter, so tests can hand in a fake.
      Everything the plugin shows is converted here into plain dicts with stable keys, so a change of the internal
      dictionaries of Reticulum (the core is pinned to rns 1.6.2) cannot leak into the pages.
"""
from __future__ import annotations

import asyncio
import os
import re
import time
from dataclasses import dataclass
from typing import Any, Callable

HASH_RE = re.compile(r"[0-9a-f]{32}")
ASPECT_RE = re.compile(r"[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)+")
# Interfaces that only connect local programs to the shared instance (see interface_stats for why they are skipped).
LOCAL_INTERFACE_TYPES = ("LocalServerInterface", "LocalClientInterface")
PROBE_ASPECT = "rnstransport.probe"          # what `rnprobe` uses by default
PROBE_BASE_TIMEOUT = 12.0                     # seconds, the same base value rnprobe uses
PROBE_MAX_TIMEOUT = 120.0                     # never wait longer than this for one probe
PATH_WAIT_MAX = 60.0                          # never wait longer than this for a requested path


class AdapterError(Exception):
    """A problem the user should see. `code` is stable (for the API), `message` is plain English."""
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code, self.message = code, message


def parse_hash(text: Any) -> bytes:
    """Destination hash typed by a person (32 hex characters) -> bytes. Anything else is an AdapterError."""
    value = str(text or "").strip().lower().replace("<", "").replace(">", "")
    if not HASH_RE.fullmatch(value):
        raise AdapterError("invalid_hash", "not a valid destination hash (32 hex characters)")
    return bytes.fromhex(value)


def _hex(value: Any) -> str | None:
    return value.hex() if isinstance(value, (bytes, bytearray)) else (None if value is None else str(value))


@dataclass
class ProbeResult:
    """Outcome of one probe packet. `state`: delivered | timeout | cancelled | send_failed."""
    state: str
    rtt: float | None = None            # seconds
    hops: int | None = None
    rssi: float | None = None           # dBm, only when a radio interface reported it
    snr: float | None = None            # dB
    detail: str = ""


class RnsAdapter:
    """Reads and changes Reticulum state on behalf of the plugin."""

    def __init__(self, lib: Any) -> None:
        self.lib = lib

    # -- the running Reticulum instance ----------------------------------------------
    def _reticulum(self) -> Any:
        instance = self.lib.Reticulum.get_instance()
        if instance is None:
            raise AdapterError("no_instance", "Reticulum is not running in this process")
        return instance

    # -- rnstatus -----------------------------------------------------------------------
    def interface_stats(self) -> dict[str, Any]:
        """Interfaces and totals, like `rnstatus`: {"transport_id", "uptime", "rxb", ..., "interfaces": [...]}."""
        raw = self._reticulum().get_interface_stats()
        if not raw:
            raise AdapterError("unavailable", "Reticulum returned no interface statistics")
        interfaces = [self._interface(i) for i in raw.get("interfaces", [])]
        # Reticulum's own rxb/txb count only the traffic of the transport instance. An instance that does not
        # forward traffic for others (transport off, the normal case for a client node) reports 0 there although its
        # radio is busy. total_rxb/total_txb add up the real interfaces instead, so they match what each interface
        # shows. The local shared-instance interfaces are skipped: their bytes are the same bytes again.
        counted = [i for i in interfaces if i["type"] not in LOCAL_INTERFACE_TYPES]
        return {
            "transport_id": _hex(raw.get("transport_id")),
            "uptime": raw.get("transport_uptime"),
            "rxb": raw.get("rxb", 0), "txb": raw.get("txb", 0),
            "rxs": raw.get("rxs", 0), "txs": raw.get("txs", 0),
            "total_rxb": sum(i["rxb"] or 0 for i in counted), "total_txb": sum(i["txb"] or 0 for i in counted),
            "interfaces": interfaces,
        }

    def _interface(self, i: dict[str, Any]) -> dict[str, Any]:
        radio = None
        if any(k in i for k in ("frequency", "sf", "bandwidth")):
            radio = {k: i.get(k) for k in (
                "frequency", "bandwidth", "sf", "cr", "txpower", "airtime_short", "airtime_long",
                "channel_load_short", "channel_load_long", "noise_floor", "interference",
                "rssi", "snr", "signal_quality")}
        return {
            "name": i.get("name"), "short_name": i.get("short_name"), "type": i.get("type"),
            "online": bool(i.get("status")), "mode": self._mode_name(i.get("mode")),
            "bitrate": i.get("bitrate"),
            "rxb": i.get("rxb", 0), "txb": i.get("txb", 0), "rxs": i.get("rxs", 0), "txs": i.get("txs", 0),
            "announce_queue": i.get("announce_queue"), "held_announces": i.get("held_announces"),
            "clients": i.get("clients"), "peers": i.get("peers"),
            "radio": radio,
        }

    def _mode_name(self, mode: Any) -> str:
        """Interface mode number -> the names Reticulum uses (full, access point, ...). Unknown numbers stay numbers."""
        try:
            from_lib = self.lib.Interfaces.Interface.Interface
            names = {from_lib.MODE_FULL: "full", from_lib.MODE_POINT_TO_POINT: "point-to-point",
                     from_lib.MODE_ACCESS_POINT: "access point", from_lib.MODE_ROAMING: "roaming",
                     from_lib.MODE_BOUNDARY: "boundary", from_lib.MODE_GATEWAY: "gateway"}
            return names.get(mode, str(mode))
        except Exception:
            return str(mode)

    # -- rnpath -------------------------------------------------------------------------
    def paths(self, max_hops: int | None = None) -> list[dict[str, Any]]:
        """The path table, nearest destinations first: [{"hash","via","hops","interface","expires","timestamp"}]."""
        table = self._reticulum().get_path_table(max_hops) or []
        rows = [{"hash": _hex(e.get("hash")), "via": _hex(e.get("via")), "hops": e.get("hops"),
                 "interface": e.get("interface"), "expires": e.get("expires"), "timestamp": e.get("timestamp")}
                for e in table]
        return sorted(rows, key=lambda r: (r["hops"] if r["hops"] is not None else 1 << 30, r["hash"] or ""))

    def path_info(self, destination: bytes) -> dict[str, Any]:
        """What Reticulum knows about the way to one destination."""
        RNS, reticulum = self.lib, self._reticulum()
        if not RNS.Transport.has_path(destination):
            return {"hash": destination.hex(), "has_path": False, "hops": None, "next_hop": None, "interface": None}
        interface = reticulum.get_next_hop_if_name(destination)
        return {"hash": destination.hex(), "has_path": True, "hops": RNS.Transport.hops_to(destination),
                "next_hop": _hex(reticulum.get_next_hop(destination)),
                "interface": None if interface in (None, "None") else interface}

    def request_path(self, destination: bytes) -> None:
        """Ask the network for a path (the answer arrives later as an announce)."""
        self.lib.Transport.request_path(destination)

    def identity_info(self, destination: bytes) -> dict[str, Any]:
        """Which identity stands behind a hash, like a read-only `rnid`.

        The hash may be a destination hash (an LXMF address, a node hash) or an identity hash; both are tried.
        Reticulum only knows an identity after it has heard an announce of it, so "unknown" is a normal answer.
        Nothing is created, stored or sent here.
        """
        RNS = self.lib
        identity = RNS.Identity.recall(destination)
        kind = "destination"
        if identity is None:
            identity = RNS.Identity.recall(destination, from_identity_hash=True)
            kind = "identity"
        if identity is None:
            return {"hash": destination.hex(), "known": False, "kind": None, "identity_hash": None}
        return {"hash": destination.hex(), "known": True, "kind": kind, "identity_hash": _hex(identity.hash)}

    def drop_path(self, destination: bytes) -> bool:
        """Forget the stored path; True when there was one."""
        return bool(self._reticulum().drop_path(destination))

    # -- rnprobe ------------------------------------------------------------------------
    def probe_timeout(self, destination: bytes) -> float:
        """The wait time rnprobe uses (base + first hop estimate, at least the medium path timeout), capped."""
        r = self._reticulum()
        wanted = max(PROBE_BASE_TIMEOUT + float(r.get_first_hop_timeout(destination) or 0),
                     float(r.get_medium_path_timeout() or 0))
        return min(wanted, PROBE_MAX_TIMEOUT)

    async def wait_for_path(self, destination: bytes, timeout: float, poll: float = 0.1,
                            cancelled: Callable[[], bool] = lambda: False) -> bool:
        """Request a path if there is none and wait for it without blocking the event loop."""
        RNS = self.lib
        if RNS.Transport.has_path(destination):
            return True
        RNS.Transport.request_path(destination)
        deadline = time.monotonic() + min(timeout, PATH_WAIT_MAX)
        while not RNS.Transport.has_path(destination) and time.monotonic() < deadline and not cancelled():
            await asyncio.sleep(poll)
        return bool(RNS.Transport.has_path(destination))

    async def probe(self, destination: bytes, aspect: str = PROBE_ASPECT, size: int = 16,
                    poll: float = 0.1, cancelled: Callable[[], bool] = lambda: False) -> ProbeResult:
        """Send ONE probe packet and wait for its delivery proof, like `rnprobe`. Never blocks the event loop.

        Raises AdapterError when the probe cannot even be built (no path, identity unknown, wrong aspect)."""
        RNS = self.lib
        timeout = self.probe_timeout(destination)
        if not await self.wait_for_path(destination, timeout, poll, cancelled):
            raise AdapterError("no_path", "no path to the destination (path request timed out)")
        if cancelled():
            return ProbeResult("cancelled")
        identity = RNS.Identity.recall(destination)
        if identity is None:
            raise AdapterError("unknown_identity", "the destination's identity is not known (no announce heard yet)")
        if not ASPECT_RE.fullmatch(aspect):
            raise AdapterError("invalid_aspect", "aspect must look like app.aspect, e.g. rnstransport.probe")
        app_name, aspects = RNS.Destination.app_and_aspects_from_name(aspect)
        target = RNS.Destination(identity, RNS.Destination.OUT, RNS.Destination.SINGLE, app_name, *aspects)
        if target.hash != destination:
            raise AdapterError("hash_mismatch", f"the hash does not belong to the aspect {aspect}")

        packet = RNS.Packet(target, os.urandom(size))
        packet.pack()
        receipt = packet.send()
        if not receipt:
            return ProbeResult("send_failed", detail="the packet could not be sent")
        deadline = time.monotonic() + timeout
        while receipt.status == RNS.PacketReceipt.SENT and time.monotonic() < deadline:
            if cancelled():
                return ProbeResult("cancelled")
            await asyncio.sleep(poll)
        if receipt.status != RNS.PacketReceipt.DELIVERED:
            return ProbeResult("timeout", detail=f"no reply within {timeout:.0f} s")
        proof = getattr(receipt, "proof_packet", None)
        return ProbeResult("delivered", rtt=receipt.get_rtt(), hops=RNS.Transport.hops_to(destination),
                           rssi=getattr(proof, "rssi", None), snr=getattr(proof, "snr", None))
