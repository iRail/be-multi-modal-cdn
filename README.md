# Belgian multimodal Linked Connections CDN

Publishes De Lijn, MIVB/STIB and TEC GTFS from [FlatTurtle](https://gtfs.flatturtle.cloud/) as Linked Connections **2.0-alpha**, using the pinned **gtfs2lc 2.5.0** Arrow publisher.

| Operator | Spatial regions | Source |
| --- | ---: | --- |
| De Lijn | 16 | [Latest GTFS](https://gtfs.flatturtle.cloud/delijn/_latest/delijn-gtfs.zip) |
| MIVB/STIB | 4 | [Latest GTFS](https://gtfs.flatturtle.cloud/stib-mivb/_latest/stib-mivb-gtfs.zip) |
| TEC | 8 | [Latest GTFS](https://gtfs.flatturtle.cloud/tec/_latest/tec-gtfs.zip) |

Region counts reflect the networks' geographic extent. The converter selects hubs by trip coverage and assigns stops to their nearest hub; these are spatial partitions, not administrative boundaries. Each operator has its own manifest. All scheduled transport modes are included: buses, trams and metro as well as any rail services. Raw GTFS identifiers remain intact under separate operator namespaces. Feeds and operator attribution are configured in [datasets/networks.json](datasets/networks.json); [upstream operator terms](https://data.belgianmobility.io/en/terms.html) apply.

Every build includes departures in **[build time − 3 hours, build time + 72 hours)**: 75 hours total, including three hours in the past. This is an exact 75-hour UTC interval, including across daylight-saving changes. Arrivals may fall after the end if their departure falls within the interval. Service days use `Europe/Brussels`; overnight trips from earlier service days are included before trimming to the requested bounds. No realtime credentials are needed and no realtime feed is advertised.

The [GitHub Actions workflow](.github/workflows/publish-datasets.yml) checks daily at **08:37 UTC**, publishing on even UTC epoch days for a true two-day cadence across month and year boundaries. It also builds on changes to publishing inputs on `main`, and supports manual runs. Pull requests run offline fixture tests only. Scheduled builds may be delayed by GitHub.

To enable publication, push to `main`, select **Settings → Pages → Build and deployment → GitHub Actions**, then run **Actions → Publish Belgian multimodal datasets → Run workflow**.

The default Pages base is `https://irail.github.io/be-multi-modal-cdn/`:

- `sources.json`: planner-compatible source catalogue.
- `networks.json`: operator status, attribution, counts and actual coverage.
- `<operator>/manifest.jsonld`: current timetable (`delijn`, `stib-mivb`, `tec`).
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

Generated files go to `build/datasets-site/`, with temporary work and logs in `build/datasets-work/`. Options include `--base-url https://example.org/project/`, `--previous build/datasets-previous`, `--registry <file>`, `--out <directory>`, `--work <directory>` and `--now <ISO timestamp>`. For offline builds use `--archives <directory>` containing `delijn.zip`, `stib-mivb.zip` and `tec.zip`. Generated directories must be beneath `build/` or the system temporary directory.

Publisher adapted from the railway dataset workflow in [iRail/traindown-pebble](https://github.com/iRail/traindown-pebble).
