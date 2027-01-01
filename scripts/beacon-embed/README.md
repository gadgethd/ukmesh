# UKMesh production Beacon views

The release builds Beacon from the repository root with `docker build -f Dockerfile.beacon-web .` after initialising `third_party/beacon-web`. The companion origin serves Chats from `/srv/beacon-feed` and the separate Packets build from `/srv/beacon-packets`. Deploy the companion image and its updated `origins.conf` before switching the website.

The www gateway requires the existing public packet projection at `beacon-packets:8098` on the website network. It supplies packet lists, details, scopes and the live socket. Keep the projection's privacy checks in place. The website strips visitor cookies and authorisation before proxying requests.

For a standalone UI preview, run `bash scripts/beacon-embed/build.sh /path/to/empty-directory` with Node 26 and the Beacon submodule initialised. This builds the committed website and pinned Beacon sources in an isolated directory. Use this only with the www gateway that provides the public feed, revision checks and packet projection. The default standalone builds stay independent of that gateway.

Serve the resulting `frontend/dist` at the website root and `third_party/beacon-web/dist` under `/tools/beacon/`. Keep old hashed assets available when switching HTML. Check that the embedded Packets view starts with the filters, expands rows and ignores any saved standalone region. Opening packets.html directly should retain the Beacon toolbar. Check that the Chats view connects and opens public channels.

## VPS packet service and chat history

The companion overlay runs `deploy/companions/packets.cjs` from the backend
image. Set `BEACON_PACKET_ORIGIN` to the internal Beacon origin on the shared
application network. Keep port 8098 internal. Validate with
`NODE_PATH="$PWD/backend/node_modules" node --test deploy/companions/packets.test.cjs`.
Packet reads require a matching public CoreScope record and stable Beacon
registry and privacy generation through the request.

The optional history job runs on the database host. On a new, ready public
projection only, run `scripts/beacon-history/init.sql` once with psql and
`ON_ERROR_STOP=1` as the job owner. Keep the archive schema inaccessible to
serving roles. Schedule `bash scripts/beacon-history/history.sh` every five
minutes under the backup operator. It uses `BACKUP_BEACON_POSTGRES_CONTAINER`
and `BEACON_PUBLIC_PROJECTION_DATABASE`. The archive retains 30 days.
On a revision change the job revalidates observations against current source
visibility before restoring eligible messages. A registry change stops the
job until the operator reviews the new channel set and archives the old
schema separately. Never reuse historical policy rows with a new registry.
