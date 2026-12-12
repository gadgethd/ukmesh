# UKMesh production Beacon views

Run `bash scripts/beacon-embed/build.sh /path/to/empty-directory` with Node 26 and the Beacon submodule initialised. This builds the committed website and pinned Beacon sources in an isolated directory. Use this only with the www gateway that provides the public feed, revision checks and packet projection. The default standalone builds stay independent of that gateway.

Serve the resulting `frontend/dist` at the website root and `third_party/beacon-web/dist` under `/tools/beacon/`. Keep old hashed assets available when switching HTML. Check that the embedded Packets view starts with the filters, expands rows and ignores any saved standalone region. Opening packets.html directly should retain the Beacon toolbar. Check that the Chats view connects and opens public channels.
