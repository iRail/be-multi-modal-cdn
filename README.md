# Multimodal Linked Connections CDN

Publishes De Lijn, MIVB/STIB and TEC GTFS from [FlatTurtle](https://gtfs.flatturtle.cloud/), plus the [Eurostar timetable and realtime feed](https://transport.data.gouv.fr/datasets/eurostar-gtfs-plan-de-transport-et-temps-reel), as Linked Connections **2.0-alpha**, using the pinned **gtfs2lc 2.5.0** Arrow publisher.

| Operator | Spatial regions | Future window | Source |
| --- | ---: | --- | --- |
| De Lijn | 16 | 72 hours | [Latest GTFS](https://gtfs.flatturtle.cloud/delijn/_latest/delijn-gtfs.zip) |
| MIVB/STIB | 4 | 72 hours | [Latest GTFS](https://gtfs.flatturtle.cloud/stib-mivb/_latest/stib-mivb-gtfs.zip) |
| TEC | 8 | 72 hours | [Latest GTFS](https://gtfs.flatturtle.cloud/tec/_latest/tec-gtfs.zip) |
| Eurostar | 1 (unpartitioned) | Up to six calendar months, limited by available source data | [Latest GTFS](https://integration-storage.dm.eurostar.com/gtfs-prod/gtfs_static_commercial_v2.zip) |

Region counts reflect the networks' geographic extent. The converter selects hubs by trip coverage and assigns stops to their nearest hub; these are spatial partitions, not administrative boundaries. Each operator has its own manifest. All scheduled transport modes are included: buses, trams and metro as well as any rail services. Raw GTFS identifiers remain intact under separate operator namespaces. Feeds and operator attribution are configured in [datasets/networks.json](datasets/networks.json); [Belgian operator terms](https://data.belgianmobility.io/en/terms.html) apply.

Belgian local-transit builds include departures in **[build time − 3 hours, build time + 72 hours)**: 75 hours total, including three hours in the past. This is an exact 75-hour UTC interval, including across daylight-saving changes. Arrivals may fall after the end if their departure falls within the interval. Service days use `Europe/Brussels`; overnight trips from earlier service days are included before trimming to the requested bounds. These local feeds do not advertise realtime.

Eurostar also includes three hours of history, with a requested horizon of **six calendar months**. Its upstream GTFS currently supplies about **90 days**, so only available services are exported; the publisher does not extrapolate a timetable. The catalogue records each network's requested `windowStart`/`windowEnd` separately from its actual `coverageStart`/`coverageEnd`. The top-level window describes the local-transit default.

Eurostar is one unpartitioned network. Its sparse six-hour converter pages are combined into **UTC Monday-to-Monday weekly pages**, still limited to **50,000 rows per page**. Departure and arrival offsets, Arrow metadata and manifest bounds are rebased and validated. This reduces small-file downloads for long-distance journey planning; short searches will fetch a week's page. With the feed checked on 13 December 2026, the output was about 3.3 MiB in 14 pages, with coverage ending 12 March 2027.

The manifest links directly to Eurostar's [live GTFS-RT endpoint](https://integration-storage.dm.eurostar.com/gtfs-prod/gtfs_rt_v2.bin), with trip, stop and route identifier templates. Clients fetch this live endpoint independently of the two-day static build schedule. Every build decodes a snapshot and verifies trip-ID matches; match counts and the source timestamp are recorded in `build.json`. A valid snapshot with no TripUpdates is accepted and marked unverified. Platform children of served stations are preserved so realtime platform assignments can be resolved. This checks identifiers, not complete realtime coverage or a client's overlay implementation. Eurostar publishes under [Licence Ouverte 2.0](https://www.etalab.gouv.fr/licence-ouverte-open-licence/).

Eurostar alone enables `excludeInvalidCalls`: trips with a departure before arrival at the same stop are omitted entirely, with the original trip IDs, stop, sequence and times recorded in `build.json`. The catalogue and Actions summary show the exclusion count, and Actions emits a warning. Times are not corrected or invented. The current feed has four such trips on 8 March 2027. Other source validation errors still fail conversion.

ICE would be a useful next network, but is not configured. [GTFS.de's public long-distance feed](https://gtfs.de/en/feeds/) includes ICE and supplies 30 days; its [realtime coverage](https://gtfs.de/en/realtime/) is assembled from multiple providers and needs a specific ICE match/coverage check. [DB's official static and realtime feeds](https://developer-docs.deutschebahn.com/doku/datenstroeme/stroeme-gtfs-10582270) have stable matching trip IDs but require credentials, and document at least 30 days of static data. Neither establishes six-month coverage. A longer horizon would need a source that actually publishes it. Daily pages would be a sensible starting point for the denser ICE timetable.

The [GitHub Actions workflow](.github/workflows/publish-datasets.yml) checks daily at **08:37 UTC**, publishing on even UTC epoch days for a true two-day cadence across month and year boundaries. It also builds on changes to publishing inputs on `main`, and supports manual runs. Pull requests run offline fixture tests only. Scheduled builds may be delayed by GitHub.

To enable publication, push to `main`, select **Settings → Pages → Build and deployment → GitHub Actions**, then run **Actions → Publish multimodal datasets → Run workflow**.

The default Pages base is `https://irail.github.io/be-multi-modal-cdn/`:

- `sources.json`: planner-compatible source catalogue.
- `networks.json`: operator status, attribution, counts and actual coverage.
- `<operator>/manifest.jsonld`: current timetable (`delijn`, `stib-mivb`, `tec`, `eurostar`).
- `<operator>/releases/<release-id>/`: immutable Arrow dictionaries, spatial connection pages, station list, manifest and build provenance.
- `failures.json`: source failures from the latest build.

The workflow discovers the delivery URL from Pages, including project subpaths and custom domains. Dictionary identity IRIs use the separate `identityBase` setting in the registry. Connection IRIs use `connectionIdentityBase` and a base64url encoded 128-bit SHA-256 prefix of the converter's original connection IRI. This stable mapping avoids repeating long GTFS trip identifiers in every connection row, keeping the combined export within Pages limits. Original GTFS identifiers remain in the dictionaries; connection identities never depend on row indices. The mapping is recorded in Arrow metadata and build provenance.

De Lijn is converted in separate service-day batches to bound the converter's identity-registry memory. Batches must have byte-identical stop, route and trip dictionaries; connection pages are combined under distinct paths and transfer rules are deduplicated across batches before the exact window is applied.

Publishing validates Arrow schemas, dictionary references, stop hierarchies, chronological ordering, page metadata, manifests and exact departure bounds. Source checksums, feed information, converter version, configured regions, row counts and requested coverage are recorded in each release's `build.json`. Relevant unsupported GTFS frequencies and pathways fail conversion rather than being silently discarded.

After deployment succeeds, Actions caches the deployed site. A failed source can retain a validated previous release only while it still covers future departures, preserving its original generation time and coverage. If no generated dataset is usable, deployment fails and leaves the published site in place. Caches are best effort and may be evicted. Clients must inspect coverage and status. A successful build keeps at most one preceding unexpired release per operator when space allows. Optional preceding releases are removed oldest first to fit a 900 MB site budget; if current releases alone exceed it, deployment is blocked. Raw archives, CSV files, intermediates and logs are excluded from publication. Build logs are available as separate Actions artifacts.

Local use requires Node 24.22.3 or newer:

```sh
npm ci --prefix scripts/datasets --ignore-scripts
npm test --prefix scripts/datasets
node scripts/datasets/build.mjs
```

Generated files go to `build/datasets-site/`, with temporary work and logs in `build/datasets-work/`. Options include `--base-url https://example.org/project/`, `--previous build/datasets-previous`, `--registry <file>`, `--out <directory>`, `--work <directory>` and `--now <ISO timestamp>`. For offline builds use `--archives <directory>` containing `delijn.zip`, `stib-mivb.zip`, `tec.zip` and `eurostar.zip`. Use `--realtime-dir <directory>` with `eurostar.pb` for an offline realtime snapshot. Generated directories must be beneath `build/` or the system temporary directory.

Publisher adapted from the railway dataset workflow in [iRail/traindown-pebble](https://github.com/iRail/traindown-pebble).
