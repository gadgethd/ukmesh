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

Headline `max_index`, `peak_duct`, `pct_strong` and `pct_ducting` are computed
over UK land grid cells only, using the bundled Natural Earth 1:50m United
Kingdom boundary (`uk-boundary.geojson`, public domain). The PNG shading still
covers the full forecast area, including surrounding waters. GFS rows run
south-to-north; PNGs are flipped north-up for the map overlay.

GFS data is public domain under NOAA's NODD terms. Attribution is requested
and NOAA endorsement must not be implied. Natural Earth is public domain.

The worker switches `index.json` after publishing the complete set of forecast
images. Each manifest names its own image directory. Completed runs keep
earlier sets for seven days so an open page can finish fetching them. If a
forecast step has no valid UK land observations, the previous manifest stays
live. Test publication offline with the same Python environment:

```bash
.venv/bin/python -m unittest discover -s tropo-worker -v
```

## Glass on DEV

Set `DEV_TROPO_DATA` to the DEV directory served at `/tropo/data/` and run
the worker from the repository root.

```bash
.venv/bin/python tropo-worker/tropo_worker.py --glass --out "${DEV_TROPO_DATA:?}"
```

This option renders the model on a Web Mercator grid and shades quiet cells
in blue. The edges fade into the basemap. The UK land figures still use
the original grid. Omitting `--glass` preserves the existing PNG style.
The Glass map reads the same manifest format for every cycle.
