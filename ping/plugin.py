"""Example plugin. Copy this folder to start your own."""
import re

from samvada import ui
from samvada.plugin import Plugin

plugin = Plugin("ping")


@plugin.page("/", title="Ping", icon="radar")
async def page(ctx):
    history = ctx.kv.get("history", [])
    return ui.Page("Ping", [
        ui.Heading("Check a destination"),
        ui.Text("Shows whether a path to the destination is known and how many hops away it is."),
        ui.Form(action="ping.run", fields=[ui.Field("hash", "Destination hash")], submit="Check"),
        ui.Table(["Destination", "Result"], history[-20:]),
    ])


@plugin.action("ping.run")
async def run(ctx, values):
    dest = str(values.get("hash", "")).strip().lower()
    if not re.fullmatch(r"[0-9a-f]{32}", dest):
        result = "not a valid destination hash (32 hex characters)"
    elif ctx.rns.has_path(dest):
        result = f"path known, {ctx.rns.hops_to(dest)} hops"
    else:
        ctx.rns.request_path(dest)
        result = "no path yet, path requested"
    history = ctx.kv.get("history", [])
    history.append([dest, result])
    ctx.kv.set("history", history[-100:])
    return ui.Page("Ping", [ui.Text(f"{dest}: {result}")])


@plugin.route("GET", "/{hash}")
async def api_check(ctx, request):
    dest = request.params["hash"]
    if not re.fullmatch(r"[0-9a-f]{32}", dest):
        return 400, {"error": "invalid_hash"}
    return {"hash": dest, "has_path": ctx.rns.has_path(dest), "hops": ctx.rns.hops_to(dest)}
