"""Node admin: remote management of microReticulum nodes, as a samvada plugin.

What: node management for microReticulum nodes (provisioning protocol over an RNS link) with a declarative samvada UI.
Why:  the core stays untouched; every samvada front end can draw these pages.
How:  provision.py does the radio work. Radio requests take seconds to minutes, so each one runs in a background
      thread (plugin handlers share the core's event loop and must not block). While a job runs the page reloads
      itself; all UI state lives here, on the server.
"""
import importlib.util
import logging
import threading
import time
from pathlib import Path

from samvada import ui
from samvada.plugin import Plugin

plugin = Plugin("nodeadmin")
log = logging.getLogger("samvada.plugin.nodeadmin")

# The loader imports plugin.py as a single file, so load the sibling module by path.
_spec = importlib.util.spec_from_file_location("samvada_nodeadmin_provision", Path(__file__).with_name("provision.py"))
provision = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(provision)

IDENTITY = "plugin"  # label only: the plugin has exactly one identity


class _Host:
    """The few things ProvisionBackend expects from a NomadNet backend."""

    def __init__(self, ctx):
        self.ctx = ctx
        self.RNS = ctx.rns.lib
        self.data_dir = str(ctx.storage_path)
        self._lock = threading.Lock()
        self._nodes = {}

    def _load_identity(self, _name):
        return self.ctx.rns.identity()

    def refresh_nomad_nodes(self):
        """NomadNet nodes the core has heard; their management address can be derived from the same identity."""
        found = {}
        for a in self.ctx.lxmf.announces("nomadnetwork.node", None, 200):
            found[a["destination_hash"]] = {"name": a.get("display_name") or ""}
        with self._lock:
            self._nodes = found


class State:
    def __init__(self, backend, host):
        self.backend, self.host = backend, host
        self.lock = threading.Lock()
        self.job = None        # label of the running radio job
        self.thread = None
        self.message = ""      # result or error of the last job
        self.dest = ""
        self.data = None       # overview of the selected node
        self.donors = None     # set when the schema is missing
        self.ns = None         # selected namespace id
        self.confirm = None    # (question, action, values)

    def select(self, dest):
        if dest != self.dest:
            self.dest, self.data, self.donors, self.ns = dest, None, None, None
        self.confirm = None

    def start(self, label, fn):
        """Run fn() in a thread; only one radio job at a time."""
        with self.lock:
            if self.job:
                self.message = "Busy: %s. Wait until it has finished." % self.job
                return
            self.job, self.message, self.confirm = label, "", None

        def work():
            try:
                self.message = fn() or "%s: done." % label
            except provision.SchemaMissing as exc:
                self.donors, self.message = exc.donors, str(exc)
            except Exception as exc:  # everything ends up on the page
                log.warning("%s failed: %s", label, exc)
                self.message = "%s failed: %s" % (label, exc)
            finally:
                self.job = None

        self.thread = threading.Thread(target=work, name="nodeadmin-job", daemon=True)
        self.thread.start()


_state = None


def state(ctx):
    global _state
    if _state is None:
        host = _Host(ctx)
        _state = State(provision.ProvisionBackend(host), host)
    return _state


@plugin.on_stop()
def stop(ctx):
    """Close links, stop the reaper thread and remove our announce handler."""
    global _state
    if _state is None:
        return
    _state.backend.shutdown()
    transport = ctx.rns.lib.Transport
    for h in list(getattr(transport, "announce_handlers", [])):
        if getattr(h, "backend", None) is _state.backend:
            transport.deregister_announce_handler(h)
    _state = None


# ---------- page ----------

def _show(value):
    if isinstance(value, list):
        return "\n".join(str(v) for v in value)
    return "" if value is None else str(value)


def _current(data, ns, field):
    """The value being edited: a pending draft wins over the active value."""
    fid = field["id"]
    draft = data["drafts"].get(ns["id"], {})
    return draft[fid] if fid in draft else data["values"].get(ns["id"], {}).get(fid)


def _editable(field):
    return "read_only" not in field["flags"] and field["type"] not in ("void", "none")


def _form_field(data, ns, f):
    name, cur = "f%d" % f["id"], _current(data, ns, f)
    label = f["name"] + (" *" if "reboot_required" in f["flags"] else "")
    if "secret" in f["flags"] or "write_only" in f["flags"]:
        return ui.Field(name, label, "password", help="empty = unchanged")
    if f["type"] == "bool":
        return ui.Field(name, label, "checkbox", default=bool(cur))
    if f["type"] == "enum":
        values = f.get("enum_values") or []
        labels = f.get("enum_labels") or []
        options = [(v, labels[i] if i < len(labels) else str(v)) for i, v in enumerate(values)]
        if cur is None:
            options = [("", "-")] + options
        return ui.Field(name, label, "select", options=options, default=cur)
    if f["type"] in ("int", "float"):
        lo, hi = f.get("min_i", f.get("min_f")), f.get("max_i", f.get("max_f"))
        hint = "" if lo is None and hi is None else "range %s … %s" % (lo, hi)
        return ui.Field(name, label, "number", default=cur, help=hint)
    if f["type"] == "byteslist":
        return ui.Field(name, label, "multiline", default=_show(cur), help="one hex value per line")
    return ui.Field(name, label, "text", default=_show(cur))


def render(ctx):
    s = state(ctx)
    s.host.refresh_nomad_nodes()
    own = ctx.rns.identity().hash.hex()
    out = [ui.KeyValue([("My identity (must be in the node's allow list)", own)])]

    if s.job:
        out += [ui.Progress(None, s.job)]
    elif s.message:
        out += [ui.Text(s.message)]
    events = s.backend.events(0)["events"][-6:]

    if s.confirm and not s.job:
        question, action, values = s.confirm
        out += [ui.Heading("Please confirm"), ui.Text(question),
                ui.Button("Yes, do it", action, dict(values, confirmed=True)), ui.Button("Cancel", "cancel")]
        return ui.Page("Node admin", out)

    known = s.backend.state()
    options = [("", "- choose -")] + [(n["hash"], "%s (%s)" % (n["name"], n["hash"][:8])) for n in known["nodes"]]
    listed = {n["hash"] for n in known["nodes"]}
    options += [(d["mgmt"], "%s (NomadNet, %s)" % (d["name"] or "?", d["mgmt"][:8]))
                for d in known["derived"] if d["mgmt"] not in listed]
    out += [ui.Form("open", [
        ui.Field("node", "Node", "select", options=options, default=s.dest if s.dest in [o[0] for o in options] else ""),
        ui.Field("hash", "or hash", help="management, NomadNet or identity hash (32 hex characters)"),
    ], "Select")]

    if s.dest:
        out += [ui.Divider(), ui.Heading(s.dest)]
        if not s.job:
            out += [ui.Button("Test connection", "ping"), ui.Button("Load settings", "load"),
                    ui.Button("Disconnect", "disconnect")]
        if s.donors is not None and not s.job:
            out += [ui.Text("No stored schema for this node. Fetching it over radio takes long and has made nodes hang.")]
            out += [ui.Button("Use schema of %s (%d fields)" % (d["name"], d["fields"]), "adopt", {"donor": d["dest"]})
                    for d in s.donors]
            out += [ui.Form("fetch_schema", [_window_field()], "Fetch schema over radio")]
        out += [ui.KeyValue([("Schema cache", _cache_text(s.backend.cache_info(s.dest)))])]
        if not s.job:
            if s.data:
                out += [ui.Form("reload_schema", [_window_field()], "Reload schema over radio")]
            out += [ui.Button("Forget node", "forget")]
    if s.data:
        out += _node_view(s)
    if events:
        out += [ui.Divider(), ui.Bullets([time.strftime("%H:%M:%S ", time.localtime(e["t"])) + e["text"][:160]
                                          for e in events])]
    return ui.Page("Node admin", out, refresh_seconds=3 if s.job else 0)


CACHE_STATUS = {"none": "nothing stored", "current": "current", "stale": "outdated", "adopted": "copied from another node",
                "unchecked": "not checked yet", "unknown": "stored, not checked yet"}


def _cache_text(cache):
    text = CACHE_STATUS.get(cache["status"], cache["status"])
    if not cache["present"]:
        return text
    saved = time.strftime("%Y-%m-%d %H:%M", time.localtime(cache["saved"]))
    return "%s (%d sections, %d fields, saved %s)" % (text, cache["namespaces"], cache["fields"], saved)


def _window_field():
    return ui.Field("window", "Parallel requests", "select", options=[(n, str(n)) for n in (1, 2, 3, 4)], default=1,
                    help="1 is safest on LoRa")


def _rows(data, ns):
    drafts = data["drafts"].get(ns["id"], {})
    rows = []
    for f in ns["fields"]:
        secret = "secret" in f["flags"]
        value = data["values"].get(ns["id"], {}).get(f["id"])
        draft = drafts.get(f["id"])
        rows.append([f["name"], "***" if secret and value else _show(value),
                     ("***" if secret else _show(draft)) if f["id"] in drafts else "",
                     ", ".join(x.replace("_", " ") for x in f["flags"])])
    return rows


def _descendants(data, ns):
    """All sections below ns (children, grandchildren), in schema order."""
    ids, out = {ns["id"]}, []
    for n in data["schema"]:  # parents come before their children in the node's list
        if n.get("parent") in ids:
            ids.add(n["id"])
            out.append(n)
    return out


def _node_view(s):
    data, info = s.data, s.data["info"]
    out = [ui.KeyValue([("Firmware", info["firmware"]), ("Loaded", data["at"]),
                        ("Reboot needed", "yes" if info["needs_reboot"] else "no")])]
    if not data["schema"]:
        return out
    ids = [n["id"] for n in data["schema"]]
    if s.ns not in ids:
        s.ns = ids[0]
    ns = next(n for n in data["schema"] if n["id"] == s.ns)
    out += [ui.Form("namespace", [ui.Field("ns", "Section", "select",
                                           options=[(n["id"], n["name"]) for n in data["schema"]], default=s.ns)], "Show")]
    drafts = data["drafts"].get(ns["id"], {})
    rows = []
    for f in ns["fields"]:
        secret = "secret" in f["flags"]
        value = data["values"].get(ns["id"], {}).get(f["id"])
        draft = drafts.get(f["id"])
        rows.append([f["name"], "***" if secret and value else _show(value),
                     ("***" if secret else _show(draft)) if f["id"] in drafts else "",
                     ", ".join(x.replace("_", " ") for x in f["flags"])])
    out += [ui.Heading(ns["name"])]
    if rows:
        out += [ui.Table(["Field", "Value", "Draft", "Flags"], rows)]
    for child in _descendants(data, ns):  # a group shows what is inside it
        crows = _rows(data, child)
        out += [ui.Heading(child["name"])]
        out += [ui.Table(["Field", "Value", "Draft", "Flags"], crows)] if crows else []
    if s.job:
        return out
    fields = [_form_field(data, ns, f) for f in ns["fields"] if _editable(f)]
    if fields:
        out += [ui.Form("set", fields, "Save as draft (* needs a reboot)")]
    for f in ns["fields"]:
        if f["type"] == "void":
            out += [ui.Button("Run: %s" % f["name"], "run", {"ns": ns["id"], "field": f["id"]})]
    if drafts:
        out += [ui.Button("Commit this section", "commit"), ui.Button("Discard drafts", "discard")]
    out += [ui.Button("Refresh values", "values"), ui.Button("Reboot node", "reboot"),
            ui.Form("rename", [ui.Field("name", "My name for this node")], "Rename")]
    return out


@plugin.page("/", title="Node admin", icon="settings")
async def page(ctx):
    return render(ctx)


# ---------- actions ----------

def _reload_values(s):
    state_ = s.backend.get_state(s.dest, IDENTITY, None, True)
    s.data.update(values=state_["values"], drafts=state_["drafts"], at=time.strftime("%H:%M:%S"))


def _load(s, allow_fetch, refresh=False, window=None):
    data = s.backend.overview(s.dest, IDENTITY, allow_fetch, refresh, window)
    data["at"] = time.strftime("%H:%M:%S")
    s.data, s.donors = data, None


def action(name):
    """Register an action; afterwards the page is rendered again."""
    def deco(fn):
        async def handler(ctx, values):
            s = state(ctx)
            fn(s, values)
            return render(ctx)
        plugin.action(name)(handler)
        return fn
    return deco


def needs_node(fn):
    def wrapped(s, values):
        if not s.dest:
            s.message = "Select a node first."
        else:
            fn(s, values)
    return wrapped


@action("open")
def do_open(s, v):
    dest = str(v.get("hash") or v.get("node") or "").strip().lower()
    if not provision.HASH_RE.match(dest):
        s.message = "Choose a node or enter a hash of 32 hex characters."
        return
    s.select(dest)
    s.message = ""
    # Ask for the path right away: on LoRa the answer takes a while, and the first request then finds it ready.
    try:
        if not s.host.ctx.rns.has_path(dest):
            s.host.ctx.rns.request_path(dest)
    except Exception:
        pass


@action("cancel")
def do_cancel(s, v):
    s.confirm = None


@action("ping")
@needs_node
def do_ping(s, v):
    def job():
        r = s.backend.ping(s.dest, IDENTITY)
        return "Node answers after %s s: firmware %s, %s hops." % (r["seconds"], r["info"]["firmware"], r["hops"])
    s.start("Test connection", job)


@action("load")
@needs_node
def do_load(s, v):
    s.start("Load settings", lambda: _load(s, False))


@action("fetch_schema")
@needs_node
def do_fetch(s, v):
    window = int(v.get("window") or 1)
    s.start("Fetch schema", lambda: _load(s, True, window=window))


@action("reload_schema")
@needs_node
def do_reload_schema(s, v):
    window = int(v.get("window") or 1)
    if not v.get("confirmed"):
        s.confirm = ("Reload the whole schema over radio? This takes long and has made nodes hang.",
                     "reload_schema", {"window": window})
        return
    s.start("Reload schema", lambda: _load(s, True, True, window))


@action("forget")
@needs_node
def do_forget(s, v):
    if s.job:
        s.message = "Busy: %s. Wait until it has finished." % s.job
        return
    if not v.get("confirmed"):
        s.confirm = ("Forget this node? Its name and stored schema are deleted on this host.", "forget", {})
        return
    s.backend.forget(s.dest)
    s.select("")
    s.message = "Node forgotten."


@action("adopt")
@needs_node
def do_adopt(s, v):
    def job():
        s.backend.adopt_schema(s.dest, IDENTITY, v.get("donor", ""))
        _load(s, False)
    s.start("Use stored schema", job)


@action("namespace")
def do_namespace(s, v):
    s.ns = int(v.get("ns") or 0)


@action("values")
@needs_node
def do_values(s, v):
    if s.data:
        s.start("Refresh values", lambda: _reload_values(s))


@action("set")
@needs_node
def do_set(s, v):
    """Send only the fields that differ from what the page showed."""
    if not s.data:
        return
    ns = next((n for n in s.data["schema"] if n["id"] == s.ns), None)
    if ns is None:
        return
    changes = {}
    for f in ns["fields"]:
        key = "f%d" % f["id"]
        if not _editable(f) or key not in v:
            continue
        new, cur = v[key], _current(s.data, ns, f)
        if ("secret" in f["flags"] or "write_only" in f["flags"]) and new == "":
            continue
        if f["type"] == "bool":
            changed = bool(new) != bool(cur)
        elif f["type"] == "byteslist":
            new = str(new).split()
            changed = [x.lower() for x in new] != [str(x).lower() for x in (cur or [])]
        elif f["type"] in ("int", "float", "enum"):
            if new == "" or new is None:
                continue  # an emptied number field means "leave it alone"
            changed = cur is None or float(new) != float(cur)
        else:
            changed = str(new) != _show(cur)
        if changed:
            changes[f["id"]] = new
    if not changes:
        s.message = "Nothing changed."
        return

    def job():
        r = s.backend.set_state(s.dest, IDENTITY, {ns["id"]: changes})
        _reload_values(s)
        errors = ", ".join("field %s: %s" % (e["field"], e["error"]) for e in r["field_errors"])
        return "Saved as draft: %d field(s). %s" % (r["applied"], errors)
    s.start("Save draft", job)


def _commit(s, ns_id):
    r = s.backend.commit(s.dest, IDENTITY, [ns_id])
    _reload_values(s)
    s.data["info"]["needs_reboot"] = r["needs_reboot"]
    return "Committed: %d. %s" % (r["applied"], "Reboot the node to apply." if r["needs_reboot"] else "")


@action("commit")
@needs_node
def do_commit(s, v):
    if not s.data:
        return
    ns_id = s.ns
    ns = next(n for n in s.data["schema"] if n["id"] == ns_id)
    drafts = s.data["drafts"].get(ns_id, {})
    risky = [f["name"] for f in ns["fields"] if f["id"] in drafts and "reboot_required" in f["flags"]]
    if risky and not v.get("confirmed"):
        s.confirm = ("Commit %s? Wrong radio or interface values make a remote node unreachable."
                     % ", ".join(risky), "commit", {})
        return
    s.start("Commit", lambda: _commit(s, ns_id))


@action("discard")
@needs_node
def do_discard(s, v):
    if not s.data:
        return
    ns_id = s.ns

    def job():
        s.backend.discard(s.dest, IDENTITY, [ns_id])
        _reload_values(s)
    s.start("Discard drafts", job)


@action("run")
@needs_node
def do_run(s, v):
    """Void fields are commands (e.g. clear storage): set the field, then commit its section."""
    if not s.data:
        return
    ns_id, fid = int(v["ns"]), int(v["field"])
    ns = next(n for n in s.data["schema"] if n["id"] == ns_id)
    name = next(f["name"] for f in ns["fields"] if f["id"] == fid)
    if s.data["drafts"].get(ns_id):
        s.message = "This section has drafts that would be committed too. Commit or discard them first."
        return
    if not v.get("confirmed"):
        s.confirm = ("Run '%s' on the node?" % name, "run", {"ns": ns_id, "field": fid})
        return

    def job():
        s.backend.set_state(s.dest, IDENTITY, {ns_id: {fid: None}})
        return _commit(s, ns_id)
    s.start("Run %s" % name, job)


@action("reboot")
@needs_node
def do_reboot(s, v):
    if not v.get("confirmed"):
        s.confirm = ("Reboot the node now?", "reboot", {})
        return

    def job():
        r = s.backend.reboot(s.dest, IDENTITY)
        s.data = None
        return "Reboot sent%s." % ("" if r["acked"] else " (no answer, normal while restarting)")
    s.start("Reboot", job)


@action("disconnect")
@needs_node
def do_disconnect(s, v):
    s.backend.disconnect(s.dest, IDENTITY)
    s.message = "Disconnected."


@action("rename")
@needs_node
def do_rename(s, v):
    s.backend.rename(s.dest, v.get("name", ""))
    s.message = "Renamed."
