# nodeadmin – remote management of microReticulum nodes (samvada plugin)

Runs the node management of bindu (provisioning protocol over an RNS link, `rnstransport.remote.management`) inside
samvada. Needs no core change. Every samvada front end (web, TUI, app) shows the page "Node admin".

## Install (on the samvada host)
    sudo cp -r nodeadmin /opt/samvada/plugins/
    sudo systemctl restart samvada          # plugins are found at start
    curl -X POST -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d '{}' \
         http://127.0.0.1:8000/api/v1/plugins/nodeadmin/enable
(or enable it in the plugin list of the UI). Remove: disable, then delete the folder.

## Allow the plugin on your nodes (once per samvada host)
The plugin has its OWN identity (not the core's). Its hash is shown at the top of the page ("My identity"). Put that
hash into `mgmt_allowed` of every node it should manage. The identity file lives in
`/opt/samvada/data/plugin-data/nodeadmin/identity` (mode 600) – back it up with the data folder, never commit it.

## Use
1. Pick a node (managed before, or derived from a NomadNet node the core has heard) or paste a hash.
2. "Test connection", then "Load settings". If no schema is stored, use the schema of a similar node or fetch it over radio.
3. Change values -> "Save as draft" -> "Commit this section". Fields marked * need a reboot; committing them asks first.
4. Long radio jobs run in the background; the page shows a progress bar and refreshes itself. One job at a time.

## Tests
    pip install samvada pytest aiohttp
    BINDU_SRC=/path/to/bindu python -m pytest tests     # uses bindu's simulated node (tests/fakedevice.py)

## Notes
- `provision.py` is bindu 0.1.3's `provision.py` (same licence as bindu), only the import of two small helpers was inlined.
- Not carried over from bindu yet: bulk schema options (window), per-node cache status text, node forget (planned).
- Plugins run in the core process with its rights (see docs/plugin-api-v1.md). Reboot, commit and factory-type commands ask for confirmation.
