# UKMesh production Beacon views

The release builds Beacon from the repository root with `docker build -f Dockerfile.beacon-web .` after initialising `third_party/beacon-web`. The companion origin serves Chats from `/srv/beacon-feed` and the separate Packets build from `/srv/beacon-packets`. Deploy the companion image and its updated `origins.conf` before switching the website.

The www gateway requires the existing public packet projection at `beacon-packets:8098` on the website network. It supplies packet lists, details, scopes and the live socket. Keep the projection's privacy checks in place. The website strips visitor cookies and authorisation before proxying requests.

For a standalone UI preview, run `bash scripts/beacon-embed/build.sh /path/to/empty-directory` with Node 26 and the Beacon submodule initialised. This builds the committed website and pinned Beacon sources in an isolated directory. Use this only with the www gateway that provides the public feed, revision checks and packet projection. The default standalone builds stay independent of that gateway.

Serve the resulting `frontend/dist` at the website root and `third_party/beacon-web/dist` under `/tools/beacon/`. Keep old hashed assets available when switching HTML. Check that the embedded Packets view starts with the filters, expands rows and ignores any saved standalone region. Opening packets.html directly should retain the Beacon toolbar. Check that the Chats view connects and opens public channels.
