# HopReach workspace

The UK Mesh website exposes the themed map and planner at `/hopreach` when
the website image is built with `VITE_HOPREACH_ENABLED=true`. The release
workflow selects the website flag independently through `DEV_HOPREACH_ENABLED` and
`UKMESH_HOPREACH_ENABLED`. For local Compose builds, use
`VITE_DEV_HOPREACH_ENABLED` for `website-dev` and
`VITE_HOPREACH_ENABLED` for the public website.

## Enable the workspace

1. Select the reviewed backend and website images from the same revision.
   Set `HOPREACH_PUBLIC_PLANS_DIRECTORY=/var/lib/meshcore-hopreach` on the
   chosen backend to enable the workspace API and expire previously stored plans.
2. Choose a matching `HOPREACH_PUBLIC_NETWORK` for the backend and calculator.
   Production uses `ukmesh`. The isolated DEV stack uses `test` and its own
   RF volume. Set `RF_PUBLIC_PROJECTION_OUTPUT_DIRECTORY` to the published
   output. The read-only Compose path is `/var/lib/meshcore-hopreach-rf/output`.
   DEV can use a synthetic fixture marked `"projection_network":"test"`.
   Metadata and tiles require matching public visibility proofs. Verify
   Standard and Precision with published fixtures before exposing the controls.
3. Enable the website flag and route through that site's gateway. With a
   custom DEV virtual host, include the packaged `nginx.hopreach.conf` and
   `nginx.hopreach-headers.conf` within the site configuration. If the DEV
   gateway uses a different backend alias, set `$hopreach_backend` after
   including `nginx.hopreach.conf` in that server block. Both the public API
   and RF projection then use the matching site backend.
4. Verify desktop and mobile navigation, repeaters, published coverage tiers,
   and local planner and simulator saves and exports. Rehearse public replay
   with a synthetic packet. Check the UI with coverage unavailable.

The existing app still reads metadata and tiles from `/rf-coverage/`. Its
calculator schedule and private GPU route operate independently of the
website flag. Preserve the production broker and RF volume during an upgrade.
[RF rollout and GPU verification](rf-coverage-rollout.md#live-verification)

Coverage is computed by the existing HopReach worker. Observed links in this
workspace come from a bounded sample of resolved paths backed by public
packet observations from the selected network. The simulator can also use
its terrain model when observations are sparse.

The browser stores saved plans and simulation setups. Plan exports download
as JSON or KML. Previous share links are retired and stored plans expire on
their original seven-day schedule. Public replay returns traffic timing, frame metadata
and public path evidence. The simulator displays unavailable evidence when
a packet or path falls outside the public view.

To roll back the website, turn the build flag off and restore the previous
signed website release. The calculator continues to run
on its regular schedule. The [RF rollout runbook](rf-coverage-rollout.md)
covers calculator recovery and the [source offer](../rf-coverage/SOURCE-OFFER.md)
identifies the corresponding HopReach source.
