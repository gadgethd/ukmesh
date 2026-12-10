# HopReach workspace

The UK Mesh website exposes the themed map and planner at `/hopreach` when
the website image is built with `VITE_HOPREACH_ENABLED=true`. A share link opens
the same workspace with a proposed plan. The release workflow selects the
website flag independently through `DEV_HOPREACH_ENABLED` and
`UKMESH_HOPREACH_ENABLED`. For local Compose builds, use
`VITE_DEV_HOPREACH_ENABLED` for `website-dev` and
`VITE_HOPREACH_ENABLED` for the public website.

## Enable the DEV candidate

1. Select the reviewed backend and website images from the same revision.
   Set `HOPREACH_PUBLIC_PLANS_DIRECTORY=/var/lib/meshcore-hopreach` on the
   chosen backend. The Compose volume persists shares across restarts.
2. Set `HOPREACH_PUBLIC_NETWORK=test` for both the isolated test backend
   and its existing calculator. Give that calculator its own RF output
   volume. Point `RF_PUBLIC_PROJECTION_OUTPUT_DIRECTORY` to the resulting
   publication or a synthetic fixture marked `"projection_network":"test"`.
   The read-only Compose path is `/var/lib/meshcore-hopreach-rf/output`.
   Metadata and tiles need matching public visibility proofs. Verify the
   product exists before offering Standard or Precision coverage.
3. Enable the website flag and route through that site's gateway. With a
   custom DEV virtual host, include the packaged `nginx.hopreach.conf` and
   `nginx.hopreach-headers.conf` within the site configuration. If the DEV
   gateway uses a different backend alias, set `$hopreach_backend` after
   including `nginx.hopreach.conf` in that server block. Both the public API
   and RF projection then use the matching site backend.
4. Verify desktop and mobile navigation, visible repeaters, available
   coverage tiers, planner and simulator controls, a share link in a fresh
   browser, and public replay from a synthetic packet. Check unavailable
   coverage and incomplete packet evidence separately.

Coverage is computed by the existing HopReach worker. Observed links in this
workspace come from a bounded sample of resolved paths backed by public
packet observations from the selected network. The simulator can also use
its terrain model when observations are sparse.

Shared links expire after seven days. Proposed locations and antenna
settings are stored with the link. The browser keeps names and notes for
local plans and exports. Public replay returns traffic timing, frame metadata
and public path evidence. The simulator displays unavailable evidence when
a packet or path falls outside the public view.

To roll back the website, turn the build flag off and restore the previous
signed website release. Keep the existing share volume so unexpired plans can
be reopened after restoring the workspace. The calculator continues to run
on its regular schedule. The [RF rollout runbook](rf-coverage-rollout.md)
covers calculator recovery and the [source offer](../rf-coverage/SOURCE-OFFER.md)
identifies the corresponding HopReach source.
