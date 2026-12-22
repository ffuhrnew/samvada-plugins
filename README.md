# samvada-plugins

Plugins for [samvada](https://github.com/ffuhrnew/samvada), the Reticulum/LXMF messenger core.

| Folder | What it is |
|---|---|
| `rnstools/` | Diagnostics for the Reticulum instance inside samvada: interface status (`rnstatus`), path table (`rnpath`), probe (`rnprobe`), and a console for `rnstatus` / `rnpath` / `rnid` command lines. Pages: Status, Paths, Probe, Console. |
| `nodeadmin/` | Remote management of microReticulum nodes over a Reticulum link: show and change settings, reboot. Page: Node admin. See `nodeadmin/INSTALL.md`. |
| `ping/` | The small example plugin shipped with the core (path check by destination hash), kept here unchanged as a reference. |
| `systemd/hardening.conf` | Optional systemd drop-in that confines the service (read-only file system except its own folders, only the RNode device). |
| `tests/` | Tests for `rnstools` and `nodeadmin` (no radio hardware needed). |

Plugins run inside the samvada process and are not sandboxed. Install only plugins you trust.

## Install

On the machine that runs samvada (default layout: service `samvada`, folder `/opt/samvada`).
Each block is meant to be pasted as a whole. They use `bash -e` (not `-x`), so the token is never printed.

1. Copy the plugin and restart the service (the core finds new plugins at start):

```
bash -e <<'SH'
git clone https://github.com/ffuhrnew/samvada-plugins.git ~/samvada-plugins
sudo cp -r ~/samvada-plugins/rnstools /opt/samvada/plugins/
sudo systemctl restart samvada
SH
```

2. Switch it on (plugins are off until enabled; it takes effect at once). The token is read from the
   service's env file and not shown:

```
bash -e <<'SH'
T=$(sudo grep ^SAMVADA_TOKEN= /opt/samvada/samvada.env | cut -d= -f2-)
curl -s -X POST -H "Authorization: Bearer $T" http://127.0.0.1:8000/api/v1/plugins/rnstools/enable; echo
SH
```

Four entries appear in the app: Status, Paths, Probe, Console. If the plugin does not show up,
`GET /api/v1/plugins` lists the reason in its `errors` field.

3. Check it without the app:

```
bash -e <<'SH'
T=$(sudo grep ^SAMVADA_TOKEN= /opt/samvada/samvada.env | cut -d= -f2-)
U=http://127.0.0.1:8000/api/v1/plugins/rnstools/api
curl -s -H "Authorization: Bearer $T" $U/status | python3 -m json.tool   # like rnstatus
curl -s -H "Authorization: Bearer $T" $U/paths  | python3 -m json.tool   # like rnpath -t (add ?max_hops=4)
SH
```

## What the pages do

- **Status**: every interface with online state, traffic counters and, for an RNode, frequency, bandwidth, SF, CR, TX power, noise floor, RSSI, SNR and channel load. Refreshes every 5 s.
- **Paths**: path table, plus show / request / drop for one destination hash. A path request is sent at most every 10 s. The answer arrives as an announce.
- **Probe**: sends a few small packets to the probe destination of a node and shows round-trip time, hops, RSSI and SNR.
  The target must be a transport node with `respond_to_probes = yes`; a plain LXMF address does not answer a probe.

- **Console**: type `rnstatus -t`, `rnstatus -s traffic`, `rnstatus -j`, `rnpath -t -m 4`, `rnpath <hash>`, `rnpath -d <hash>` or `rnid <hash>` (which identity is behind an address, read only);
  `help`, `rnstatus -?` and `rnpath -?` list the options. It is **not a shell**: the line is matched against this fixed
  list of commands and answered from the running Reticulum instance. Nothing else is run, no Python, no programs.
  Path requests from the console share the 10 s limit with the Paths page.

Probe limits (to protect a shared LoRa channel): at most 3 packets per run, 1 to 64 bytes, 15 s between packets,
60 s pause after a run, one run at a time. The values are at the top of `rnstools/plugin.py`.

HTTP routes of `rnstools` (under `/api/v1/plugins/rnstools/api`): `GET /status`, `GET /paths`, `GET /{hash}` (same answer as `ping`).

## nodeadmin

Install, enabling and the allow list on your nodes are described in [nodeadmin/INSTALL.md](nodeadmin/INSTALL.md).

## Optional: harden the service

Tested on a Raspberry Pi 5 with an RNode on `/dev/RNode` (udev name, group `dialout`): the service stayed up
and kept the RNode open.

```
bash -e <<'SH'
sudo mkdir -p /etc/systemd/system/samvada.service.d
sudo cp ~/samvada-plugins/systemd/hardening.conf /etc/systemd/system/samvada.service.d/hardening.conf
sudo systemctl daemon-reload
sudo systemctl restart samvada
sleep 15
systemctl is-active samvada
sudo fuser -v /dev/RNode
SH
```

Good when the service is `active` and `fuser` shows `samvada` on the RNode. Roll back:

```
bash -e <<'SH'
sudo rm /etc/systemd/system/samvada.service.d/hardening.conf
sudo systemctl daemon-reload
sudo systemctl restart samvada
SH
```

Notes: only `/opt/samvada/data` and `/opt/samvada/reticulum` stay writable. If the RNode is re-plugged and comes back
as another `ttyACM` number, restart the service (or use the `char-ttyACM` line in the file). The
`systemd-analyze security` score only improves a little (8.4 to 8.2), because the drop-in limits file system and
devices, not system calls or namespaces.

## Notes from use

- After a restart of the service the path table is empty until announces arrive again; ask for paths on the Paths page.
- The RNode must be readable by the service user (group `dialout` on Debian), otherwise Reticulum logs
  `Permission denied: '/dev/RNode'` and retries silently.

## Tests

`pytest tests` (needs the samvada core from its repository and `rns`; no radio needed).

## License

Apache-2.0, the same as samvada itself, see `LICENSE` and `NOTICE`. samvada builds on Reticulum and LXMF by Mark Qvist
and shares the spirit of the Reticulum License (not for systems designed to harm people, not as AI/ML training data).
We ask everyone who builds on these plugins to respect that; it is a request, not a condition of the Apache License.
Reticulum itself stays under its own license.
