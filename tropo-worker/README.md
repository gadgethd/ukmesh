# UKMesh tropo forecast worker

Fetches NOAA/NCEP GFS 0.25° pressure-level fields for the UK, computes a
low-level modified-refractivity (M) gradient, and writes one transparent PNG
per 3-hour forecast step through hour 120, plus `index.json`.

Run:

```bash
python3 -m venv .venv
.venv/bin/pip install -r tropo-worker/requirements.txt
.venv/bin/python tropo-worker/tropo_worker.py --out tropo-data
```

The website serves the output directory at `/tropo/data/` from a read-only
bind mount. To publish automatically, install the user timer on the website
host as the account that writes to the mount. Set `release_checkout` to the
absolute path of the deployed checkout in the following commands.

```bash
python3 -m venv "$HOME/.local/share/ukmesh-tropo/venv"
"$HOME/.local/share/ukmesh-tropo/venv/bin/pip" install -r "$release_checkout/tropo-worker/requirements.txt"
install -d "$HOME/.config/systemd/user" "$HOME/.config/ukmesh" "$release_checkout/tropo-data"
printf 'UKMESH_TROPO_SCRIPT="%s"\nUKMESH_TROPO_OUTPUT="%s"\n' \
  "$release_checkout/tropo-worker/tropo_worker.py" "$release_checkout/tropo-data" > "$HOME/.config/ukmesh/tropo.env"
install -m 644 "$release_checkout"/tropo-worker/systemd/ukmesh-tropo.{service,timer} "$HOME/.config/systemd/user/"
systemctl --user daemon-reload
systemctl --user enable --now ukmesh-tropo.timer
systemctl --user start ukmesh-tropo.service
```

The host must keep that user manager running between logins. After the first
successful run, verify that the website serves the manifest and at least one
image referenced by it. Check `systemctl --user list-timers ukmesh-tropo.timer`
and the service journal if the forecast grows stale.

The index is 0–150:

- `0` — standard atmosphere (`dM/dz >= 110 N/km`)
- `100` — physical ducting threshold (`dM/dz <= 0`)
- `150` — very strong duct (`dM/dz <= -55 N/km`)

The worker tests the centre of each original GFS grid cell against the UK
land boundary. The manifest's `land_cells` counts those centres. At each
forecast time, `max_index`, its `peak` coordinates, `peak_duct` and both
percentages use only land cells with finite index and duct strength values.
The percentages `pct_strong` and `pct_ducting` give the share of valid
samples reaching an index of 85 and 100 respectively. The north-up PNG
shows the entire forecast, including surrounding seas and other countries.

The default worker and supplied timer use the bundled Natural Earth 1:50m
United Kingdom boundary (`uk-boundary.geojson`, 527 cells on this GFS grid).

GFS data is public domain under NOAA's NODD terms. Attribution is requested
and NOAA endorsement must not be implied. Natural Earth is public domain.

The worker switches `index.json` after publishing the complete set of forecast
images. Each manifest names its own image directory. Completed runs keep
earlier sets for seven days so an open page can finish fetching them. Every
field must cover 49°–62° N and 12° W–5° E on a regular 0.25° grid, with
rows running west to east from the southern edge. A grid mismatch or a step
with no valid UK land observations leaves the previous forecast live.
Run the offline checks in the same Python environment.

```bash
.venv/bin/python -m unittest discover -s tropo-worker -v
```

## Glass on DEV

Set `DEV_TROPO_DATA` to the DEV directory served at `/tropo/data/` and run
the worker from the repository root.

```bash
.venv/bin/python tropo-worker/tropo_worker.py --glass --out "${DEV_TROPO_DATA:?}"
```

Glass uses only the `GBR` feature of the pinned Natural Earth 1:10m file
[`uk-operational-v1.geojson`](../rf-coverage/boundaries/uk-operational-v1.geojson).
Deploy that file with the worker in its repository location. The UK mask
includes Northern Ireland and island samples such as Orkney and Shetland.
It excludes the Isle of Man, Jersey and Guernsey. Small islands can fall
between centres on this 0.25° grid.

For a new Glass run, verify `index_scope` is `GBR-land`, `index_basis` is
`UK land cells (Natural Earth 1:10m GBR boundary)` and `land_cells` is 535
on the standard 69 × 53 grid. Regenerate forecasts from GFS fields to
update old peaks. The Web Mercator image uses interpolation, blue shading
for quiet cells and a fade at the edges only for display.
