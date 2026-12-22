"""Remote management of microReticulum nodes (provisioning protocol).

The same protocol as the RNode console of the firmware, but directly over an
RNS link to the destination ``rnstransport.remote.management`` (request path
``/provision``), without rnsapid/MeshChatX. Payload: MsgPack ``[op, seq, body]``.

The node only accepts requests from identities on its allow list; the client
logs in with one of its identities for this (link ``identify``).

Fast retries on LoRa. Small requests (GetInfo, GetCapabilities)
only wait FAST_TIMEOUT seconds and are repeated up to FAST_RETRIES times on the same
link (with a new identify before). The link is only torn down after the last
failed attempt. Link setup: shorter attempts, more attempts.

Log lines also go to the log file. A connection test sends GetInfo only, and GetSchema is only sent
after confirmation. The schema of a node of the same kind can be taken over. The cache state is
displayed, and mgmt_nodes.json is written in batches.
"""

import collections
import concurrent.futures
import contextlib
import itertools
import json
import logging
import os
import re
import threading
import time

class NomadError(Exception):
    """Error with a plain text message for the user interface."""


class DeferredWriter:
    """Bundles frequent write requests: at most one write per `delay` seconds.

    Announces often arrive every second; rewriting the whole JSON file each time
    wears out SD cards (Raspberry Pi). ``flush()`` writes at once (on exit).
    """

    def __init__(self, write, delay=30.0):
        self._write = write
        self._delay = delay
        self._lock = threading.Lock()
        self._timer = None
        self._dirty = False

    def mark(self):
        with self._lock:
            self._dirty = True
            if self._timer is None:
                self._timer = threading.Timer(self._delay, self.flush)
                self._timer.daemon = True
                self._timer.start()

    def flush(self):
        with self._lock:
            dirty, self._dirty = self._dirty, False
            timer, self._timer = self._timer, None
        if timer is not None:
            timer.cancel()
        if dirty:
            try:
                self._write()
            except Exception:
                pass

LOG = logging.getLogger("nodeadmin.provision")

HASH_RE = re.compile(r"^[0-9a-f]{32}$")
NS_ASPECTS = ("rnstransport", "remote", "management")
REQUEST_PATH = "/provision"

OP = {
    "GetSchema": 1, "GetInfo": 2, "GetCapabilities": 3, "GetState": 4, "SetState": 5,
    "Commit": 6, "Discard": 7, "FactoryReset": 8, "Reboot": 9, "Ack": 100, "Error": 101,
}
OP_NAMES = {v: k for k, v in OP.items()}
FT = {"None": 0, "Bool": 1, "Int": 2, "Float": 3, "String": 4, "Bytes": 5, "Enum": 6, "BytesList": 7, "Void": 8}
FT_NAMES = {v: k.lower() for k, v in FT.items()}
FF = {"live_apply": 1, "reboot_required": 2, "read_only": 4, "secret": 8, "write_only": 16}
ERR_NAMES = {
    0: "Ok", 1: "BadRequest", 2: "UnknownOp", 3: "UnknownNs", 4: "UnknownField", 5: "InvalidValue",
    6: "Constraint", 7: "ReadOnly", 8: "StorageError", 9: "NotInitialized", 99: "Internal",
}
# Keys in requests/responses
FK = {"id": 1, "name": 2, "type": 3, "flags": 4, "min_i": 5, "max_i": 6, "min_f": 7, "max_f": 8,
      "max_len": 9, "enum_values": 10, "enum_labels": 11, "default": 12, "element_size": 13, "max_count": 14}
IK_FIRMWARE, IK_SCHEMA_VERSION, IK_NEEDS_REBOOT, IK_SCHEMA_HASH = 1, 2, 3, 4
GK_NS_FILTER, GK_DRAFT, GK_STATE, GK_PRIOR_HASH = 1, 2, 3, 4
GSK_VALUES, GSK_DRAFTS, GSK_HASH = 1, 2, 3
CAP_ID, CAP_NAME, CAP_PARENT, CAP_FIELDS, CAP_HASH = 1, 2, 4, 5, 6
SK_APPLIED, SK_DRAFT_REBOOT, SK_FIELD_ERRORS = 1, 2, 3
CK_APPLIED, CK_NEEDS_REBOOT = 1, 2
EK_CODE, EK_MESSAGE, EK_NS, EK_FIELD = 1, 2, 3, 4
WK_COMPRESSED = 101
WK_REQ_COMPRESS = 100  # Request key: the node should compress the response with heatshrink
COMPRESSIBLE_OPS = (OP["GetSchema"], OP["GetCapabilities"], OP["GetState"])
NAME_NS, NAME_FIELD = 100, 5  # GetState: ns 100 (RNode General Config), field 5 = name of the node
MAX_NODES = 500  # Entries in mgmt_nodes.json; overheard hashes are dropped first, named entries stay
IDLE_TIMEOUT = 120  # Seconds without a request after which the management link is torn down (saves heap and airtime on the node)

# Small requests: the response fits in one packet. If it is not there after ~4 RTT, the packet is lost -> resend.
FAST_TIMEOUT = 15      # seconds per attempt
FAST_RETRIES = 3       # retries on the same link (4 attempts in total)
LINK_TRY_TIMEOUT = 15  # seconds per link setup attempt
LINK_ATTEMPTS = 3
PATH_WAIT = 25         # Seconds to wait for a path response before a link attempt is started
# SetState only writes to the draft and Discard drops it: both can be repeated without doing any harm.
# Commit, Reboot and FactoryReset are never repeated automatically.
# GetCapabilities is deliberately NOT here: its answer is a multi-packet Resource transfer and needs the long wait.
FAST_OPS = (OP["GetInfo"], OP["SetState"], OP["Discard"])
# While an answer is arriving as a Resource, the request timeout is replaced by a stall limit: the wait ends only
# when no new part has arrived for this long. Reticulum asks for a lost part again after ~4 x RTT plus grace
# time (about 60 s at RTT 8 s), so the window must be clearly longer than that, or we abort a healthy transfer.
STALL_WINDOW_MIN = 90      # seconds without progress before a running transfer is given up
STALL_WINDOW_RTT = 15      # ... or this many RTTs, whichever is longer
STALL_WINDOW_MAX = 240     # upper bound for the stall window
RECEIVE_CEILING = 600      # absolute limit for one request, whatever happens
FAST_MAX_BYTES = 300  # larger requests go as a Resource over several packets: longer timeout then
PATH_MAX_AGE = 10 ** 9  # seconds; effectively off: an existing path is used as it is, without a refresh request
PATH_REFRESH_WAIT = 4   # Seconds to wait for the response to such a refresh


HS_WINDOW_BITS = 9      # must match the firmware (heatshrink_config.h)
HS_LOOKAHEAD_BITS = 4


def heatshrink_decode(data, window_bits=HS_WINDOW_BITS, lookahead_bits=HS_LOOKAHEAD_BITS):
    """Heatshrink decoder in pure Python (the response arrives as {101: bytes} when ReqCompress was set)."""
    window = 1 << window_bits
    out = bytearray(window)  # heatshrink starts with a window of zeros
    total, pos = len(data) * 8, 0

    def take(n):
        nonlocal pos
        if pos + n > total:
            return None
        v = 0
        for _ in range(n):
            v = (v << 1) | ((data[pos >> 3] >> (7 - (pos & 7))) & 1)
            pos += 1
        return v

    while True:
        tag = take(1)
        if tag is None:
            break
        if tag:  # 1 = literal: one byte
            b = take(8)
            if b is None:
                break
            out.append(b)
        else:  # 0 = back reference: distance-1 and length-1
            idx = take(window_bits)
            cnt = take(lookahead_bits) if idx is not None else None
            if cnt is None:
                break  # padding bits at the end
            off = idx + 1
            for _ in range(cnt + 1):
                out.append(out[-off])
    return bytes(out[window:])


class ProvisionError(NomadError):
    def __init__(self, message, code=None, timeout=False):
        super().__init__(message)
        self.code = code
        self.timeout = timeout  # True: the node did not answer at all (packet loss possible), retrying makes sense


class SchemaMissing(ProvisionError):
    """No (complete) schema is stored for the node; fetching it over radio needs a confirmation."""

    def __init__(self, message, donors=None):
        super().__init__(message)
        self.donors = donors or []


# ---------- value conversion (wire <-> JSON) ----------

def to_wire(ftype, value):
    t = FT_NAMES.get(ftype, "none")
    try:
        if t == "bool":
            return bool(value)
        if t in ("int", "enum"):
            return int(value)
        if t == "float":
            return float(value)
        if t == "string":
            return "" if value is None else str(value)
        if t == "bytes":
            return bytes.fromhex(value or "")
        if t == "byteslist":
            return [bytes.fromhex(v) for v in (value or [])]
    except (ValueError, TypeError):
        raise ProvisionError("Invalid value for field type %s" % t)
    return None  # void / none


def from_wire(value):
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).hex()
    if isinstance(value, list):
        return [from_wire(v) for v in value]
    return value


def _ns_map(m):
    out = {}
    if isinstance(m, dict):
        for ns, fields in m.items():
            if isinstance(fields, dict):
                out[int(ns)] = {int(f): from_wire(v) for f, v in fields.items()}
    return out


class ProvisionBackend:
    def __init__(self, nomad, wire=None):
        """``wire(dest_hex, identity_name, data, timeout)`` -> bytes; only replaceable for tests."""
        self.nomad = nomad
        self.RNS = nomad.RNS
        self._wire = wire or self._wire_link
        self._seq = itertools.count(1)
        self._lock = threading.Lock()
        self._links = {}
        self._link_locks = {}
        self._call_locks = {}
        self._last_used = {}
        self._flat = {}  # dest -> True: the node uses the flat format {ns: {field: value}} (older firmware)
        self._stop = threading.Event()
        self._nocompress = set()  # nodes that reject ReqCompress
        self._events = collections.deque(maxlen=500)  # log for the web interface
        self._ev_id = 0
        self.cache_dir = os.path.join(nomad.data_dir, "node_cache")
        self.nodes_file = os.path.join(nomad.data_dir, "mgmt_nodes.json")
        os.makedirs(self.cache_dir, mode=0o700, exist_ok=True)
        self._nodes = self._load_json(self.nodes_file, {})
        self._trim_nodes()
        self._nodes_writer = DeferredWriter(self._write_nodes, 30.0)
        self._schema_state = {}  # dest -> {"stale": count, "at": time}: result of the last schema() run
        if wire is None:
            self.RNS.Transport.register_announce_handler(_MgmtAnnounces(self))
            threading.Thread(target=self._reap_loop, name="nodeadmin-mgmt-reaper", daemon=True).start()

    # ---------- helpers ----------

    @staticmethod
    def _load_json(path, default):
        try:
            with open(path) as fh:
                data = json.load(fh)
            return data if isinstance(data, type(default)) else default
        except (OSError, ValueError):
            return default

    @staticmethod
    def _check(dest):
        dest = (dest or "").strip().lower()
        if not HASH_RE.match(dest):
            raise ProvisionError("Target hash must be 32 hex characters")
        return dest

    def _trim_nodes(self):
        """Limits the list to MAX_NODES. Order of removal: overheard hashes only (never connected, without
        name), then nodes with a self-reported name, oldest first in each case. Own names (rename) always stay."""
        with self._lock:
            over = len(self._nodes) - MAX_NODES
            if over <= 0:
                return

            def rank(item):
                v = item[1]
                return (2 if v.get("name") else 1 if v.get("device_name") else 0, v.get("last", 0))

            for h, v in sorted(self._nodes.items(), key=rank)[:over]:
                if v.get("name"):
                    break  # everything else is our own names
                del self._nodes[h]

    def _write_nodes(self):
        with self._lock:
            data = json.loads(json.dumps(self._nodes))
        tmp = self.nodes_file + ".tmp"
        try:
            with open(tmp, "w") as fh:
                json.dump(data, fh)
            os.replace(tmp, self.nodes_file)
        except OSError:
            pass

    def _note(self, dest):
        with self._lock:
            self._nodes.setdefault(dest, {})["last"] = int(time.time())
        self._trim_nodes()
        self._nodes_writer.mark()

    def state(self):
        with self._lock:
            nodes = [{"hash": h, "name": v.get("name", ""), "last": v.get("last", 0), "_dev": v.get("device_name", "")}
                     for h, v in self._nodes.items()]
        derived = self._derived({n["hash"] for n in nodes})
        # Display name: own name > name the node reports itself (GetState ns 100, field 5)
        # > name of the NomadNet node with the same identity
        auto = {d["mgmt"]: d["name"] for d in derived if d["name"]}
        for n in nodes:
            dev = n.pop("_dev")
            if n["name"]:
                n["src"] = "alias"
            elif dev:
                n["name"], n["auto"], n["src"] = dev, True, "node"
            elif auto.get(n["hash"]):
                n["name"], n["auto"], n["src"] = auto[n["hash"]], True, "nomad"
        # Entries without a name are only overheard hashes, never connected: not in the list
        nodes = [n for n in nodes if n.get("name")]
        nodes.sort(key=lambda n: n["last"], reverse=True)
        return {"nodes": nodes, "derived": derived}

    def _derived(self, announced):
        """Management addresses that can be derived from known NomadNet nodes (same node identity)."""
        RNS = self.RNS
        out = []
        lock = getattr(self.nomad, "_lock", None) or threading.Lock()
        with lock:
            known = dict(getattr(self.nomad, "_nodes", {}) or {})
        for h, v in known.items():
            try:
                ident = RNS.Identity.recall(bytes.fromhex(h))
                if ident is None:
                    continue
                d = RNS.Destination(ident, RNS.Destination.OUT, RNS.Destination.SINGLE, *NS_ASPECTS)
            except Exception:
                continue
            out.append({"name": v.get("name", ""), "nomad": h, "mgmt": d.hash.hex(), "announced": d.hash.hex() in announced})
        out.sort(key=lambda x: x["name"].lower())
        return out

    def forget(self, dest):
        dest = self._check(dest)
        with self._lock:
            self._nodes.pop(dest, None)
        self._write_nodes()
        self.disconnect(dest)
        try:
            os.unlink(self._cache_path(dest))
        except OSError:
            pass
        for memory in (self._schema_state, self._flat):
            memory.pop(dest, None)
        self._nocompress.discard(dest)
        return {}

    def rename(self, dest, name):
        dest = self._check(dest)
        with self._lock:
            self._nodes.setdefault(dest, {})["name"] = str(name or "")[:60]
        self._trim_nodes()
        self._write_nodes()
        return {}

    def _learn_name(self, dest, values):
        """Remembers the name the node reports itself (GetState ns 100, field 5) as display name."""
        name = (values.get(NAME_NS) or {}).get(NAME_FIELD)
        if not isinstance(name, str) or not name.strip():
            return
        name = name.strip()[:60]
        dest = self._check(dest)
        with self._lock:
            entry = self._nodes.setdefault(dest, {})
            if entry.get("device_name") == name:
                return
            entry["device_name"] = name
        self._trim_nodes()
        self._nodes_writer.mark()

    # ---------- link ----------

    def _resolve_destination(self, dest, timeout):
        RNS = self.RNS
        h = bytes.fromhex(dest)
        ident = RNS.Identity.recall(h)
        if ident is None:
            if not RNS.Transport.has_path(h):
                RNS.Transport.request_path(h)
                end = time.time() + timeout
                while time.time() < end and not RNS.Transport.has_path(h):
                    time.sleep(0.1)
            ident = RNS.Identity.recall(h)
        if ident is not None:
            # Either h is the management destination itself, or any other destination
            # of the same node identity (e.g. the NomadNet address), then the management address is derived from it.
            return RNS.Destination(ident, RNS.Destination.OUT, RNS.Destination.SINGLE, *NS_ASPECTS)
        # Maybe the identity hash was given instead of the destination hash
        ident = RNS.Identity.recall(h, from_identity_hash=True)
        if ident is not None:
            return RNS.Destination(ident, RNS.Destination.OUT, RNS.Destination.SINGLE, *NS_ASPECTS)
        raise ProvisionError(
            "Unknown node: no announce and no path response for this hash "
            "(check the destination hash of rnstransport.remote.management; is the network connected?)"
        )

    def _path_age(self, h):
        """Age of the path entry in seconds, None if unknown."""
        try:
            entry = self.RNS.Transport.path_table.get(h)
            if entry:
                return time.time() - entry[0]
        except Exception:
            pass
        return None

    def _refresh_path(self, h, why):
        """Requests the path again, even if Reticulum still has an entry (which may be outdated)."""
        before = self._path_age(h)
        try:
            self.RNS.Transport.request_path(h)
        except Exception:
            return
        self._log("Path to %s refreshed (%s%s)" % (
            h.hex()[:8], why, ", %.0f s old" % before if before is not None else ""))
        end = time.time() + PATH_REFRESH_WAIT
        while time.time() < end:
            age = self._path_age(h)
            if before is not None and age is not None and age < before - 0.5:
                break  # a new path response has arrived
            time.sleep(0.1)

    def _get_link(self, dest, identity_name, timeout):
        RNS = self.RNS
        key = (dest, identity_name or "")
        with self._lock:
            lock = self._link_locks.setdefault(key, threading.Lock())
        with lock:
            link = self._links.get(key)
            if link is not None and link.status == RNS.Link.ACTIVE:
                self._touch(key)
                return link
            identity = self.nomad._load_identity(identity_name)
            destination = self._resolve_destination(dest, timeout)
            link = None
            attempts = LINK_ATTEMPTS
            for attempt in range(attempts):
                # A link that never became active makes Reticulum drop the path to the destination (Transport.expire_path).
                # So never abort before our own setup deadline, and make sure of the path before every attempt.
                if not RNS.Transport.has_path(destination.hash):
                    self._log("No path to %s yet, requesting it (up to %d s)" % (destination.hash.hex()[:8], min(timeout, PATH_WAIT)))
                    RNS.Transport.request_path(destination.hash)
                    end = time.time() + min(timeout, PATH_WAIT)
                    while time.time() < end and not RNS.Transport.has_path(destination.hash):
                        time.sleep(0.1)
                    if not RNS.Transport.has_path(destination.hash):
                        self._log("no path to %s (attempt %d/%d)" % (destination.hash.hex(), attempt + 1, attempts), True)
                        continue
                elif attempt > 0:
                    pass  # no path refresh between link attempts (by design)
                else:
                    age = self._path_age(destination.hash)
                    if age is not None and age > PATH_MAX_AGE:
                        self._refresh_path(destination.hash, "path is old")
                established, closed = threading.Event(), threading.Event()
                self._log("Setting up link to %s, attempt %d/%d" % (destination.hash.hex()[:8], attempt + 1, attempts))
                t_start = time.time()
                link = RNS.Link(
                    destination,
                    established_callback=lambda _l, e=established: e.set(),
                    closed_callback=lambda _l, c=closed: c.set(),
                )
                limit = (getattr(link, "establishment_timeout", None) or LINK_TRY_TIMEOUT) + 3
                end = time.time() + min(timeout, limit)
                while time.time() < end and not established.is_set() and not closed.is_set():
                    time.sleep(0.05)
                if established.is_set():
                    self._log("Link established after %.1f s (RTT %.1f s)" % (time.time() - t_start, link.rtt or 0))
                    break
                self._log("Link attempt %d/%d failed after %.0f s" % (attempt + 1, attempts, time.time() - t_start), True)
                try:
                    link.teardown()
                except Exception:
                    pass
                link = None
            if link is None:
                hops = RNS.Transport.hops_to(destination.hash)
                raise ProvisionError(
                    "Link to %s was not established in %d attempts (%s, %s hops): the node does not answer the "
                    "management link. Poor radio path, management disabled on the node, or wrong hash"
                    % (destination.hash.hex(), attempts,
                       "path known" if RNS.Transport.has_path(destination.hash) else "no path",
                       hops if hops != RNS.Transport.PATHFINDER_M else "?"))
            if identity is not None:
                link.identify(identity)
                # Identify and request are separate radio packets; the node should know the identity before the request
                time.sleep(self._identify_pause(link))
            self._links[key] = link
            self._touch(key)
            return link

    @staticmethod
    def _identify_pause(link):
        return min(6.0, max(1.5, (link.rtt or 1.0) * 1.5))

    def _reidentify(self, dest, identity_name):
        """Sends the identify again on the existing link (single packet, may have been lost)."""
        key = (dest, identity_name or "")
        with self._lock:
            link = self._links.get(key)
        if link is None or link.status != self.RNS.Link.ACTIVE:
            return  # no link any more: the next attempt builds a new one and identifies while doing so
        try:
            identity = self.nomad._load_identity(identity_name)
            if identity is not None:
                link.identify(identity)
                time.sleep(min(4.0, max(1.0, link.rtt or 1.0)))
        except Exception as exc:
            self._log("Repeating identify failed: %s" % exc, True)

    def _drop_link(self, dest, identity_name):
        with self._lock:
            link = self._links.pop((dest, identity_name or ""), None)
            self._last_used.pop((dest, identity_name or ""), None)
        if link is not None:
            try:
                link.teardown()
            except Exception:
                pass

    def _wire_link(self, dest, identity_name, data, timeout):
        link = self._get_link(dest, identity_name, 60)
        if link.rtt:  # a response needs at least one RTT; with an RTT of 9 s, 15 s is too short
            timeout = max(timeout, min(90, link.rtt * 4))
        done = threading.Event()
        box = {}

        def ok(receipt):
            box["response"] = receipt.response
            done.set()

        def failed(_receipt):
            box["failed"] = True
            done.set()

        receipt = link.request(REQUEST_PATH, data=data, response_callback=ok, failed_callback=failed, timeout=timeout)
        if not receipt:
            # RNS returns False when the request could not be sent (link no longer active): treat it like a
            # silent node so that call() retries and, after the last try, builds a fresh link.
            raise ProvisionError("Request could not be sent (link not active)", timeout=True)
        # The link stays up on a timeout: call() retries on it and drops it only after the last failed try.
        started = time.time()
        wait_until = started + timeout + 5        # limit while the answer has not even started
        ceiling = started + RECEIVE_CEILING       # absolute limit, also while receiving
        stall_window = min(STALL_WINDOW_MAX, max(STALL_WINDOW_MIN, (link.rtt or 1.0) * STALL_WINDOW_RTT))
        last_progress, last_change, logged = None, started, 0.0
        while not done.wait(0.5):
            now = time.time()
            if now >= ceiling:
                raise ProvisionError("Timeout: response still incomplete after %d s" % RECEIVE_CEILING, timeout=True)
            if receipt.status == self.RNS.RequestReceipt.RECEIVING:
                # The answer is arriving as a Resource: Reticulum retries lost parts itself, so only give up
                # when nothing has moved for a whole stall window (it never reports failure in this state).
                progress = receipt.get_progress()
                if progress != last_progress:
                    last_progress, last_change = progress, now
                    if progress is not None and progress - logged >= 0.25:
                        logged = progress
                        self._log("Receiving response: %d %%" % int(progress * 100))
                if now - last_change > stall_window:
                    raise ProvisionError("Timeout: response transfer stalled for %d s" % stall_window, timeout=True)
            elif now >= wait_until:
                raise ProvisionError("Timeout: no response from the node", timeout=True)
        if box.get("failed"):
            try:
                ident = self.nomad._load_identity(identity_name)
                who = ident.hash.hex() if ident is not None else (identity_name or "(keine)")
            except Exception:
                who = identity_name or "(keine)"
            raise ProvisionError(
                "No response to the request (timeout or link lost). Only if already the first "
                "request (GetInfo) is never answered: is identity %s on the node's allow list?"
                % who,
                timeout=True,
            )
        response = box.get("response")
        if isinstance(response, (bytes, bytearray)):
            return bytes(response)
        if isinstance(response, (list, tuple)):  # the firmware already delivers the response unpacked
            return list(response)
        raise ProvisionError("Unexpected response from the node (type %s: %.80r)" % (type(response).__name__, response))

    def _log(self, text, error=False):
        with self._lock:
            self._ev_id += 1
            self._events.append({"id": self._ev_id, "t": time.time(), "error": bool(error),
                                 "text": text if len(text) <= 400 else text[:400] + " …"})
        LOG.log(logging.ERROR if error else logging.INFO, text)
        try:
            self.RNS.log("nodeadmin: " + text, self.RNS.LOG_ERROR if error else self.RNS.LOG_VERBOSE)
        except Exception:
            pass

    def events(self, since=0):
        """Log lines with id > since (for the user interface)."""
        with self._lock:
            ev = [e for e in self._events if e["id"] > since]
            last = self._ev_id
        return {"events": ev, "last": last}

    # ---------- protocol ----------

    def call(self, dest, identity_name, op, payload=None, timeout=60, parallel=False, compress=False):
        """``parallel=True``: only for the schema query with window. The caller then holds the node's lock itself,
        and a timeout does not tear down the link (other requests are still running on it)."""
        from RNS.vendor import umsgpack

        dest = self._check(dest)
        if not identity_name:
            raise ProvisionError("Choose an identity: the node rejects requests without an identity from its allow list")
        seq = next(self._seq)
        want_compress = (bool(compress) and op in COMPRESSIBLE_OPS and dest not in self._nocompress
                         and (payload is None or isinstance(payload, dict)))
        if want_compress:
            payload = dict(payload or {})
            payload[WK_REQ_COMPRESS] = True
        env = [op, seq] if payload is None else [op, seq, payload]
        # The firmware expects the MsgPack structure itself in the request (not its bytes as bin) and
        # also answers with a structure; RNS packs the structure itself when sending.
        data = env
        size = len(umsgpack.packb(env))
        with self._lock:
            call_lock = self._call_locks.setdefault(dest, threading.Lock())
        opname = OP_NAMES.get(op, op)
        self._log("Request %s (op=%s seq=%s, %d bytes) to %s" % (opname, op, seq, size, dest[:8]))
        if op in FAST_OPS:
            # Small request/response = single packets without Reticulum retries: wait briefly, resend quickly
            timeout = min(timeout, FAST_TIMEOUT if size <= FAST_MAX_BYTES else 4 * FAST_TIMEOUT)
            retries = FAST_RETRIES
        elif op in (OP["GetState"], OP["GetCapabilities"]):  # both answers can be Resource transfers
            retries = 1  # The response can be a Resource transfer (a long wait makes sense), one retry is enough
        else:
            retries = 0  # never repeat writing operations automatically
        with (contextlib.nullcontext() if parallel else call_lock):  # one request at a time per node (LoRa!)
            attempt = 0
            try:
                while True:
                    try:
                        raw = self._wire(dest, identity_name, data, timeout)
                        break
                    except ProvisionError as exc:
                        if exc.timeout and attempt < retries:
                            attempt += 1
                            self._log("%s seq=%s: no response after %s s, attempt %d of %d (same link)"
                                      % (opname, seq, timeout, attempt + 1, retries + 1), True)
                            if attempt >= 2 and not parallel:  # two silent attempts: fresh link
                                self._log("%s seq=%s: rebuilding the link" % (opname, seq))
                                self._drop_link(dest, identity_name)
                            else:
                                self._reidentify(dest, identity_name)
                            continue
                        if op == OP["Reboot"] and exc.timeout:
                            self._log("Reboot seq=%s: no response, which is normal while the node restarts" % seq)
                        else:
                            self._log("%s seq=%s failed: %s" % (opname, seq, exc), True)
                        if exc.timeout and not parallel:
                            # only after the last failed attempt: drop the link, the next call builds a new one
                            self._drop_link(dest, identity_name)
                        raise
                    except Exception as exc:
                        self._log("%s seq=%s failed: %s" % (opname, seq, exc), True)
                        raise
            finally:
                self._touch((dest, identity_name or ""))
        self._log("Response %s (op=%s seq=%s): %s %.2000r" % (opname, op, seq, type(raw).__name__, raw))
        self._note(dest)
        if isinstance(raw, (bytes, bytearray)):
            try:
                resp = umsgpack.unpackb(bytes(raw))
            except Exception:
                raise ProvisionError("Cannot read the node's response")
        else:
            resp = raw
        if not isinstance(resp, list) or len(resp) < 2:
            raise ProvisionError("The node's response has an unknown format")
        rop, rseq = int(resp[0]), int(resp[1])
        body = resp[2] if len(resp) > 2 else None
        if rseq != seq:
            # RNS matches responses by request ID and only one request runs per node, so just log it
            self._log("Sequence number differs: sent %s, response %s (op %s)" % (seq, rseq, rop))
        if isinstance(body, dict) and set(body) == {WK_COMPRESSED}:
            blob = body[WK_COMPRESSED]
            try:
                body = umsgpack.unpackb(heatshrink_decode(bytes(blob)))
            except Exception as exc:
                raise ProvisionError("Cannot read compressed response: %s" % exc)
            self._log("Response unpacked: %d bytes compressed" % len(blob))
        if rop == OP["Error"]:
            code = body.get(EK_CODE, 99) if isinstance(body, dict) else 99
            msg = body.get(EK_MESSAGE, "Fehler") if isinstance(body, dict) else "Fehler"
            ns = body.get(EK_NS) if isinstance(body, dict) else None
            field = body.get(EK_FIELD) if isinstance(body, dict) else None
            text = "%s (%s)" % (msg, ERR_NAMES.get(code, code))
            if ns is not None:
                text += " ns=%s" % ns + (" field=%s" % field if field is not None else "")
            if want_compress and code in (1, 99):
                self._nocompress.add(dest)
                self._log("Node %s rejects the compression request (%s), continuing without compression"
                          % (dest[:8], text), True)
                plain = {k: v for k, v in payload.items() if k != WK_REQ_COMPRESS} or None
                return self.call(dest, identity_name, op, plain, timeout, parallel)
            raise ProvisionError(text, code)
        return body

    # ---------- operations ----------

    def info(self, dest, identity):
        try:
            body = self.call(dest, identity, OP["GetInfo"]) or {}
        except ProvisionError as exc:
            if exc.timeout:
                raise ProvisionError(
                    "The link is up, but the node does not answer GetInfo (%d attempts). It is probably busy or hard to reach: "
                    "wait a few minutes and try again. A reboot through nodeadmin only works "
                    "while the node still answers." % (FAST_RETRIES + 1),
                    timeout=True,
                ) from exc
            raise
        return {
            "firmware": body.get(IK_FIRMWARE),
            "schema_version": body.get(IK_SCHEMA_VERSION),
            "needs_reboot": bool(body.get(IK_NEEDS_REBOOT)),
            "schema_hash": body.get(IK_SCHEMA_HASH),
        }

    def capabilities(self, dest, identity):
        """Namespaces of the node. Newer firmware delivers maps (id, name, hash), older only a list of IDs."""
        body = self.call(dest, identity, OP["GetCapabilities"], timeout=90, compress=True) or []
        out = []
        for e in body:
            if isinstance(e, dict):
                out.append({
                    "id": int(e.get(CAP_ID)),
                    "name": str(e.get(CAP_NAME) or ""),
                    "parent": int(e.get(CAP_PARENT) or 0),
                    "fields": int(e.get(CAP_FIELDS) or 0),
                    "hash": int(e.get(CAP_HASH) or 0),
                })
            elif isinstance(e, int) and not isinstance(e, bool):
                out.append({"id": e, "name": "", "parent": 0, "fields": 0, "hash": 0})
        return out

    def _parse_schema(self, body):
        out = []
        for entry in body or []:
            if not isinstance(entry, list) or len(entry) < 3:
                continue
            v2 = len(entry) >= 4
            parent = int(entry[2] or 0) if v2 else 0
            raw = entry[3] if v2 else entry[2]
            fields = []
            for f in raw or []:
                if not isinstance(f, dict):
                    continue
                ftype = int(f.get(FK["type"], 0))
                flags = int(f.get(FK["flags"], 0) or 0)
                field = {
                    "id": int(f.get(FK["id"])),
                    "name": f.get(FK["name"]),
                    "type": FT_NAMES.get(ftype, "none"),
                    "type_id": ftype,
                    "flags": [k for k, bit in FF.items() if flags & bit],
                }
                for key in ("min_i", "max_i", "min_f", "max_f", "max_len", "element_size", "max_count"):
                    if f.get(FK[key]) is not None:
                        field[key] = f.get(FK[key])
                if f.get(FK["enum_values"]) is not None:
                    field["enum_values"] = list(f.get(FK["enum_values"]))
                    field["enum_labels"] = list(f.get(FK["enum_labels"]) or [])
                if f.get(FK["default"]) is not None:
                    field["default"] = from_wire(f.get(FK["default"]))
                fields.append(field)
            out.append({"id": int(entry[0]), "name": str(entry[1]), "parent": parent, "fields": fields})
        return out

    def _cache_path(self, dest):
        return os.path.join(self.cache_dir, dest + ".json")

    SCHEMA_CHUNK = 10  # namespaces per GetSchema request in the first round; every further round halves it (small responses get lost less often on LoRa)
    SCHEMA_TRIES = 3    # attempts per chunk before it counts as missing in this round (only without window)
    SCHEMA_ROUNDS = 5   # rounds: from the second one on, only what is still missing is fetched
    SCHEMA_ROUND_PAUSE = 20.0  # seconds of pause between two rounds (the channel should recover)
    SCHEMA_PAUSE = 3.0  # seconds of pause between two chunks
    SCHEMA_WAIT = 30    # seconds to wait per single request: a single namespace response is small
    SCHEMA_DEADLINE = 600  # upper limit in seconds per node: an unreachable node does not block any longer
    SCHEMA_WINDOW = 1   # requests open at the same time; 1 = one after another (default), more only if explicitly requested

    def _write_json(self, path, obj):
        tmp = path + ".tmp"
        try:
            with open(tmp, "w") as fh:
                json.dump(obj, fh)
            os.replace(tmp, path)
        except OSError:
            try:
                os.unlink(tmp)
            except OSError:
                pass

    def schema(self, dest, identity, refresh=False, schema_hash=None, allow_fetch=True, window=None):
        """Schema per namespace; cached by hash (saves LoRa airtime).

        Missing namespaces are fetched in chunks and stored after each chunk. The cache is never
        emptied: ``refresh`` fetches everything again but only overwrites what actually arrives.
        ``allow_fetch=False``: if something is missing, nothing is asked over radio; SchemaMissing is raised
        (GetSchema has already made nodes hang).
        """
        dest = self._check(dest)
        caps = self.capabilities(dest, identity)
        if schema_hash is None and any(not c["hash"] for c in caps):
            schema_hash = self.info(dest, identity).get("schema_hash")
        for cap in caps:
            if not cap["hash"] and schema_hash:  # older firmware: only the overall schema hash from GetInfo
                cap["hash"] = int(schema_hash)
        by_id = {c["id"]: c for c in caps}
        cache = self._load_json(self._cache_path(dest), {})
        found, missing, stale = {}, [], set()
        shared, from_shared = ({} if refresh else self._shared_index(dest)), []
        for cap in caps:
            hit = None if refresh else cache.get(str(cap["id"]))
            if hit and cap["hash"] and hit.get("hash") == cap["hash"]:
                found[cap["id"]] = hit["ns"]
            elif cap["hash"] and (cap["id"], cap["hash"]) in shared:
                # same hash = same schema: take it over from another node, without radio
                found[cap["id"]] = shared[(cap["id"], cap["hash"])]
                from_shared.append(cap["id"])
            elif hit and not refresh:
                # Schema known, hash differs: use the stored schema right away, do not ask the node first
                found[cap["id"]] = hit["ns"]
                stale.add(cap["id"])
            else:
                missing.append(cap["id"])

        if from_shared:
            self._log("Schema: %d of %d namespaces taken from the cache of other nodes (same hash), no radio"
                      % (len(from_shared), len(caps)))
        if stale:
            self._log("Hash differs for %d of %d namespaces (%s), using the stored schema ('Reload schema' fetches it from the node)"
                      % (len(stale), len(caps), ", ".join(str(n) for n in sorted(stale))))
        if missing and not allow_fetch:
            raise SchemaMissing(
                "No complete schema is stored for this node (%d of %d namespaces missing)."
                % (len(missing), len(caps)),
                self._schema_donors(dest, {c["id"] for c in caps}),
            )

        def store():
            out = dict(cache)
            for nid, ns in found.items():
                if nid in stale:  # never cache an outdated schema as current
                    continue
                h = by_id.get(nid, {}).get("hash")
                if h:  # do not cache without a hash (otherwise never current)
                    out[str(nid)] = {"hash": h, "ns": ns}
            self._write_json(self._cache_path(dest), out)

        # Rounds: whatever arrives is stored at once. Every further round only fetches what is still missing.
        if from_shared:
            store()  # otherwise the cache of this node is missing (set_state reads the field types from it)
        window = max(1, int(window or self.SCHEMA_WINDOW))
        tries = self.SCHEMA_TRIES if window == 1 else 1  # with a window, the further rounds do the retrying
        deadline = time.time() + self.SCHEMA_DEADLINE
        pending = [missing[i:i + self.SCHEMA_CHUNK] for i in range(0, len(missing), self.SCHEMA_CHUNK)]
        still = []

        def fetch(part):
            n_tries = tries if len(part) == 1 else 1  # large chunks are split in the next round
            wait = min(120, self.SCHEMA_WAIT + 5 * (len(part) - 1))
            for attempt in range(n_tries):
                if time.time() > deadline:
                    return None
                try:
                    return self.call(dest, identity, OP["GetSchema"], {GK_NS_FILTER: part},
                                     timeout=wait, parallel=window > 1, compress=True)
                except ProvisionError as exc:
                    if not exc.timeout:
                        raise
                    self._log("GetSchema %s: no response, attempt %d of %d" % (part, attempt + 1, n_tries), True)
            return None

        def take(part, body):
            if body is None:
                still.append(part)
                return
            got = set()
            for ns in self._parse_schema(body):
                found[ns["id"]] = ns
                got.add(ns["id"])
            store()
            rest = [n for n in part if n not in got]  # a response without the requested namespace counts as missing
            if rest:
                still.append(rest)

        with self._lock:
            call_lock = self._call_locks.setdefault(dest, threading.Lock())
        # With a window, this function holds the node's lock itself; the single requests then run without their own lock.
        with (call_lock if window > 1 else contextlib.nullcontext()):
            for rnd in range(self.SCHEMA_ROUNDS):
                if not pending or time.time() > deadline:
                    break
                if rnd:
                    self._log("Schema: %d namespaces still missing, round %d of %d, fetching only those"
                              % (sum(len(p) for p in pending), rnd + 1, self.SCHEMA_ROUNDS), True)
                    time.sleep(self.SCHEMA_ROUND_PAUSE)
                still = []
                if window > 1:
                    with concurrent.futures.ThreadPoolExecutor(max_workers=window) as pool:
                        futs = {pool.submit(fetch, part): part for part in pending}
                        for fut in concurrent.futures.as_completed(futs):
                            take(futs[fut], fut.result())
                else:
                    for i, part in enumerate(pending):
                        if i:
                            time.sleep(self.SCHEMA_PAUSE)
                        take(part, fetch(part))
                pending = [h for p in still for h in ((p[:len(p) // 2], p[len(p) // 2:]) if len(p) > 1 else (p,))]
            if window > 1 and pending:
                self._drop_link(dest, identity)  # the next call builds the link again
        failed = []
        for part in pending:
            if all(str(n) in cache for n in part):
                # Node does not answer: stored (possibly outdated) schema for exactly these namespaces
                self._log("GetSchema %s unanswered, using the cached schema (hash differs)" % part, True)
                for n in part:
                    found[n] = cache[str(n)]["ns"]
                    stale.add(n)
            else:
                failed.extend(part)
        self._schema_state[dest] = {"stale": len(stale), "at": time.time(), "missing": failed}
        if failed:
            # The progress is saved: the next attempt only fetches the missing namespaces.
            raise ProvisionError(
                "Schema incomplete: %d of %d namespaces missing (%s). What has arrived is stored; "
                "a new attempt only fetches the missing ones." % (len(failed), len(caps), ", ".join(str(n) for n in failed)),
                timeout=True)
        return [found[c["id"]] for c in caps if c["id"] in found]

    def _shared_index(self, dest):
        """{(namespace id, hash): schema} from the caches of all other nodes (only entries confirmed by the node)."""
        out = {}
        try:
            names = sorted(os.listdir(self.cache_dir))
        except OSError:
            return out
        for fname in names:
            other = fname[:-5]
            if not fname.endswith(".json") or other == dest or not HASH_RE.match(other):
                continue
            for nid, hit in self._load_json(os.path.join(self.cache_dir, fname), {}).items():
                try:
                    h = int(hit.get("hash") or 0)
                    if h and not hit.get("adopted"):
                        out[(int(nid), h)] = hit["ns"]
                except (ValueError, TypeError, AttributeError, KeyError):
                    continue
        return out

    def _schema_donors(self, dest, ids):
        """Stored schemas of other nodes with exactly the same namespace IDs (can be taken over without radio traffic)."""
        out = []
        try:
            names = sorted(os.listdir(self.cache_dir))
        except OSError:
            return out
        for fname in names:
            other = fname[:-5]
            if not fname.endswith(".json") or other == dest or not HASH_RE.match(other):
                continue
            cache = self._load_json(os.path.join(self.cache_dir, fname), {})
            try:
                if not cache or {int(k) for k in cache} != set(ids) or any(h.get("adopted") for h in cache.values()):
                    continue
                fields = sum(len(h["ns"].get("fields", [])) for h in cache.values())
            except (ValueError, KeyError, TypeError, AttributeError):
                continue
            with self._lock:
                name = self._nodes.get(other, {}).get("name", "")
            out.append({"dest": other, "name": name or other[:8], "namespaces": len(cache), "fields": fields})
        return out

    def adopt_schema(self, dest, identity, donor):
        """Takes over the stored schema of a node of the same kind (missing namespaces only, without GetSchema).

        The entries are marked with hash 0: they count as "not confirmed by the node" and are never
        replaced automatically over radio. Differences occur at most in default values.
        """
        dest = self._check(dest)
        donor = self._check(donor)
        if donor == dest:
            raise ProvisionError("A node cannot take over its own schema")
        caps = self.capabilities(dest, identity)
        match = {d["dest"] for d in self._schema_donors(dest, {c["id"] for c in caps})}
        if donor not in match:
            raise ProvisionError("The schema of %s does not match the namespaces of this node" % donor[:8])
        src = self._load_json(self._cache_path(donor), {})
        cache = self._load_json(self._cache_path(dest), {})
        added = 0
        for nid, hit in src.items():
            if nid not in cache:
                cache[nid] = {"hash": 0, "ns": hit["ns"], "adopted": donor}
                added += 1
        self._write_json(self._cache_path(dest), cache)
        self._log("Schema of %s taken over (%d namespaces), not confirmed by the node" % (donor[:8], added))
        return {"namespaces": added, "donor": donor}

    def cache_info(self, dest, node_hash=None):
        """State of a node's schema cache for display."""
        dest = self._check(dest)
        path = self._cache_path(dest)
        cache = self._load_json(path, {})
        if not cache:
            return {"present": False, "status": "none"}
        try:
            saved = os.path.getmtime(path)
        except OSError:
            saved = 0
        fields, adopted, hashes = 0, set(), set()
        for hit in cache.values():
            try:
                fields += len(hit["ns"].get("fields", []))
                if hit.get("adopted"):
                    adopted.add(hit["adopted"])
                if hit.get("hash"):
                    hashes.add(int(hit["hash"]))
            except (KeyError, TypeError, AttributeError, ValueError):
                pass
        state = self._schema_state.get(dest)
        from_state = False
        if adopted:
            status = "adopted"
        elif node_hash is not None and len(hashes) == 1:
            # Firmware 1.86: one overall hash for all namespaces, directly comparable with the hash from GetInfo
            status = "current" if hashes == {int(node_hash)} else "stale"
        elif state is not None:
            # Newer firmware: one hash per namespace (GetCapabilities). The overall hash from GetInfo changes with
            # every commit and per node and is useless for comparison; what counts is the last run of schema().
            status = "stale" if state["stale"] else "current"
            from_state = True
        elif node_hash is not None:
            status = "unchecked"  # Namespace hashes are only checked when the node is opened (costs one more request)
        else:
            status = "unknown"
        out = {"present": True, "status": status, "namespaces": len(cache), "fields": fields, "saved": saved,
               "adopted": sorted(adopted)}
        if from_state:
            out["stale_namespaces"] = state["stale"]
            out["checked"] = state["at"]
        return out

    def _types(self, dest, identity):
        cache = self._load_json(self._cache_path(dest), {})
        if not cache:
            self.schema(dest, identity, allow_fetch=False)  # without cache: SchemaMissing instead of GetSchema over radio
            cache = self._load_json(self._cache_path(dest), {})
        types = {}
        for nid, hit in cache.items():
            for f in hit["ns"]["fields"]:
                types[(int(nid), f["id"])] = f
        return types

    def overview(self, dest, identity, allow_fetch=True, refresh=False, window=None):
        """Everything for display: info, schema, values, drafts and cache state."""
        info = self.info(dest, identity)
        if allow_fetch:
            # Fetch values before the (large) schema: right after a long schema transfer, responses failed to arrive
            st = self.get_state(dest, identity, None, True)
            schema = self.schema(dest, identity, refresh, info.get("schema_hash"), window=window)
        else:
            # No GetSchema over radio: if something is missing, this fails at once (SchemaMissing), before the expensive GetState
            schema = self.schema(dest, identity, False, info.get("schema_hash"), allow_fetch=False)
            st = self.get_state(dest, identity, None, True)
        return {"info": info, "schema": schema, "values": st["values"], "drafts": st["drafts"],
                "cache": self.cache_info(dest)}

    def ping(self, dest, identity):
        """Connection test: link and GetInfo, nothing else (no schema, no GetState)."""
        dest = self._check(dest)
        t0 = time.time()
        info = self.info(dest, identity)
        seconds = time.time() - t0
        link = self._links.get((dest, identity or ""))
        hops = None
        try:
            target = getattr(getattr(link, "destination", None), "hash", None) or bytes.fromhex(dest)
            hops = self.RNS.Transport.hops_to(target)
            if hops == self.RNS.Transport.PATHFINDER_M:
                hops = None
        except Exception:
            pass
        rtt = getattr(link, "rtt", None) if link is not None else None
        return {"info": info, "seconds": round(seconds, 1), "rtt": round(rtt, 2) if rtt else None, "hops": hops,
                "cache": self.cache_info(dest, info.get("schema_hash"))}

    def get_state(self, dest, identity, ns=None, drafts=True):
        payload = {}
        if ns:
            payload[GK_NS_FILTER] = [int(n) for n in ns]
        if drafts:
            payload[GK_DRAFT] = True
        body = self.call(dest, identity, OP["GetState"], payload or None, timeout=90, compress=True) or {}
        if not isinstance(body, dict):
            body = {}
        vals = body.get(GSK_VALUES)
        wrapped = all(k in (GSK_VALUES, GSK_DRAFTS, GSK_HASH) for k in body) and (
            vals is None or (isinstance(vals, dict) and all(isinstance(v, dict) for v in vals.values())))
        if wrapped:
            self._flat.pop((dest or "").strip().lower(), None)
            res = {
                "values": _ns_map(vals),
                "drafts": _ns_map(body.get(GSK_DRAFTS)),
                "hash": body.get(GSK_HASH),
            }
        else:
            # flat format (older firmware): {ns: {field: value}}
            self._flat[(dest or "").strip().lower()] = True
            res = {"values": _ns_map(body), "drafts": {}, "hash": None}
        self._learn_name(dest, res["values"])
        return res

    @staticmethod
    def _validate(f, value):
        """Checks a value against the limits from the schema before it is sent over radio."""
        t, name = f["type"], f["name"]
        if t in ("int", "float"):
            try:
                v = int(value) if t == "int" else float(value)
            except (TypeError, ValueError):
                raise ProvisionError("'%s': number expected" % name)
            lo, hi = (f.get("min_i"), f.get("max_i")) if t == "int" else (f.get("min_f"), f.get("max_f"))
            if (lo is not None and v < lo) or (hi is not None and v > hi):
                raise ProvisionError("'%s': %s is outside the range %s … %s" % (name, v, lo, hi))
        elif t == "enum":
            try:
                v = int(value)
            except (TypeError, ValueError):
                raise ProvisionError("'%s': invalid choice" % name)
            if f.get("enum_values") is not None and v not in f["enum_values"]:
                raise ProvisionError("'%s': choice %s is not allowed" % (name, v))
        elif t == "string":
            if f.get("max_len") and len(str(value or "").encode("utf-8")) > f["max_len"]:
                raise ProvisionError("'%s': text longer than %d bytes" % (name, f["max_len"]))
        elif t == "byteslist":
            items = [str(x) for x in (value or [])]
            if f.get("max_count") is not None and len(items) > f["max_count"]:
                raise ProvisionError("'%s': at most %d entries allowed, got %d" % (name, f["max_count"], len(items)))
            size = f.get("element_size")
            for it in items:
                if not re.fullmatch(r"[0-9a-fA-F]+", it) or len(it) % 2:
                    raise ProvisionError("'%s': '%s' is not a hex value" % (name, it))
                if size and len(it) != int(size) * 2:
                    raise ProvisionError("'%s': '%s' has %d instead of %d hex characters" % (name, it, len(it), int(size) * 2))
            if len({i.lower() for i in items}) != len(items):
                raise ProvisionError("'%s': duplicate entries" % name)

    def set_state(self, dest, identity, changes):
        """changes: {nsId: {fieldId: value}}; the types come from the node's schema."""
        dest = self._check(dest)
        if not isinstance(changes, dict) or not changes:
            raise ProvisionError("No changes given")
        types = self._types(dest, identity)
        wire = {}
        for ns, fields in changes.items():
            if not isinstance(fields, dict):
                raise ProvisionError("Invalid changes")
            wf = {}
            for fid, value in fields.items():
                f = types.get((int(ns), int(fid)))
                if f is None:
                    raise ProvisionError("Field %s/%s is not in the schema" % (ns, fid))
                if "read_only" in f["flags"]:
                    raise ProvisionError("Field '%s' is read only" % f["name"])
                self._validate(f, value)
                wf[int(fid)] = to_wire(f["type_id"], value)
            wire[int(ns)] = wf
        def send(flat):
            payload = wire if flat else {GK_STATE: wire}
            body = self.call(dest, identity, OP["SetState"], payload, timeout=90) or {}
            errors = [
                {"ns": int(e[0]), "field": int(e[1]), "code": int(e[2]), "error": ERR_NAMES.get(int(e[2]), "Unknown")}
                for e in (body.get(SK_FIELD_ERRORS) or [])
            ]
            return body, errors

        known = self._flat.get(dest)
        body, errors = send(bool(known))
        if known is None and not int(body.get(SK_APPLIED, 0) or 0) and errors and all(
                e["ns"] == GK_STATE and e["code"] == 3 for e in errors):
            # The node read the envelope {3: {...}} as namespace 3: it expects the flat format
            self._log("SetState: node %s expects the flat format, sending again" % dest)
            self._flat[dest] = True
            body, errors = send(True)
        return {"applied": int(body.get(SK_APPLIED, 0) or 0), "draft_reboot": bool(body.get(SK_DRAFT_REBOOT)), "field_errors": errors}

    def commit(self, dest, identity, ns=None):
        payload = {GK_NS_FILTER: [int(n) for n in ns]} if ns else None
        body = self.call(dest, identity, OP["Commit"], payload, timeout=90) or {}
        return {"applied": int(body.get(CK_APPLIED, 0) or 0), "needs_reboot": bool(body.get(CK_NEEDS_REBOOT))}

    def discard(self, dest, identity, ns=None):
        payload = [int(n) for n in ns] if ns else None
        body = self.call(dest, identity, OP["Discard"], payload, timeout=60) or {}
        return {"applied": int(body.get(CK_APPLIED, 0) or 0)}

    def factory_reset(self, dest, identity):
        body = self.call(dest, identity, OP["FactoryReset"], timeout=60) or {}
        return {"needs_reboot": bool(body.get(CK_NEEDS_REBOOT))}

    def reboot(self, dest, identity):
        acked = True
        try:
            self.call(dest, identity, OP["Reboot"], timeout=10)
        except ProvisionError as exc:
            if not exc.timeout:
                # No link, unknown node, no identity or error response from the node (e.g. UnknownOp):
                # the reboot was not triggered, so do not report it as sent
                raise
            # Timeout after the request was sent: the node is probably already rebooting
            acked = False
        self._drop_link(self._check(dest), identity)
        return {"acked": acked}

    def _touch(self, key):
        with self._lock:
            if key in self._links:
                self._last_used[key] = time.time()

    def _reap_loop(self):
        """Tears down management links unused for longer than IDLE_TIMEOUT (never during a running request)."""
        while not self._stop.wait(15):
            now = time.time()
            with self._lock:
                idle = [k for k in list(self._links) if now - self._last_used.get(k, 0) > IDLE_TIMEOUT]
                locks = {k: self._call_locks.get(k[0]) for k in idle}
            for key in idle:
                cl = locks.get(key)
                if cl is not None and cl.locked():
                    continue
                self._log("Link to %s closed after %s s idle" % (key[0], IDLE_TIMEOUT))
                self._drop_link(*key)

    def disconnect(self, dest, identity=None):
        """Tears down the management link to the node (without identity: all links to this node)."""
        dest = self._check(dest)
        with self._lock:
            keys = [k for k in self._links if k[0] == dest and (not identity or k[1] == identity)]
        for key in keys:
            self._log("Link to %s disconnected on request (identity %s)" % (key[0], key[1] or "-"))
            self._drop_link(*key)
        if not keys:
            self._log("Disconnect: no open link to %s" % dest)
        return {"closed": len(keys)}

    def flush(self):
        """Runs bundled writes at once."""
        self._nodes_writer.flush()

    def shutdown(self):
        self._stop.set()
        self.flush()
        for key in list(self._links):
            self._drop_link(*key)


class _MgmtAnnounces:
    aspect_filter = "rnstransport.remote.management"

    def __init__(self, backend):
        self.backend = backend

    def received_announce(self, destination_hash, announced_identity, app_data):
        self.backend._note(destination_hash.hex())
