# Evidence for the DEV network maps

With the backend lockfile installed, run these from the repository root.

```sh
python3 backend/scripts/test_relay_archive.py
python3 backend/scripts/relay_archive.py /path/to/offline-daily-export /path/to/local-aggregates
```

The builder reads matching `nodes.csv.gz`, `packets.csv.gz` and
`raw_packets.csv.gz` from the November sample format. It needs Python 3.10+
and the same Node installation as the backend. It verifies the ordering of
the two reception exports. Only the three public aggregate files go into
the DEV build. Keep the source data, generated station directory and graph
outside Git.

## Reading the maps

[MeshCore packet format](https://github.com/meshcore-dev/MeshCore/blob/main/docs/packet_format.md)
distinguishes accumulated flood paths (0 and 1) from the remaining route
on a direct packet (2 and 3). A packet identifier covers the payload and
can occur on more than one route. Receptions of the same packet do not
increase the distinct packet count for a link.

For the regional map, compare the first transport code on route 0 against
known public scope names. The [firmware region map](https://github.com/meshcore-dev/MeshCore/blob/main/src/helpers/RegionMap.cpp)
uses the region's forwarding settings on each repeater. We can observe
relays forwarding a scope without knowing every rule configured on them.
Multiple matching public names or conflicting codes on copies of a packet
leave that packet unattributed. Unknown scopes still count as scoped traffic.
The archive map requires four distinct packets for a named scope. It uses
unambiguous two- or three-byte repeater prefixes and at least three packets
and 10% of that scope at each contributing relay. The published positions
are rounded to 0.05 degrees. Region shapes use the site's land and relay
support model. Sparse scopes can have points without a shape. Observers
and opted-out stations are excluded.

For the topology map, check the recorded path against its wire bytes.
Only adjacent, unambiguous three-byte relay hashes count. Each edge stores
the two local indexes, total distinct packets and two directional counts.
An observation in both directions on a single packet contributes once to
the total and cannot support either directional threshold. The map shows
every pair supported by at least four distinct packets overall. Links with
four or more packets each way are cyan. The rest are grey. Selecting a
relay shows both counts. These observations cannot establish reliable
two-way reception, line of sight or transmitter location.

## Worker rollout

The producer now rejects direct routes before queueing observations. Deploy
the producer and worker together and let old queued jobs drain before checking
a fresh graph. Existing live counts are historical. These changes do not rewrite
them. A managed link rebuild is a separate operational decision. The region
worker changes its decode cache namespace so the next successful refresh
uses the updated policy. The archive builder never updates a live database.
