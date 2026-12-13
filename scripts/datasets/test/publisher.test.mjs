import assert from 'node:assert/strict';
import { mkdtemp, mkdir, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import bindings from 'gtfs-realtime-bindings';
import { tableFromIPC } from 'apache-arrow';
import { strToU8, zipSync } from 'fflate';
import { buildSite, checkRealtime, download, networkWindow, validateRegistry } from '../build.mjs';
import { activeServiceIds, extractGtfs, localDate } from '../gtfs.mjs';
import { readJson, releasePath, validateRelease } from '../release.mjs';

const NOW = '2026-11-28T00:00:00Z';
const NETWORK = {
  id: 'test-rail', sourceId: 'test.rail', name: 'Test railway', country: 'BE', timeZone: 'Europe/Brussels',
  gtfs: 'https://example.org/rail.zip', regions: 4, serviceDaysPerBatch: 1,
  documentation: 'https://example.org/data', license: 'https://creativecommons.org/licenses/by/4.0/', rights: 'Test operator',
};
const EXTERNAL = { id: 'be-sncb', name: 'SNCB/NMBS', country: 'BE', manifest: 'https://irail.github.io/iRail-cdn/manifest.jsonld', documentation: 'https://github.com/iRail/iRail-cdn' };
const registry = networks => ({ identityBase: 'https://example.org/id', networks });

function fixtureZip(change = () => {}) {
  const files = {
    'agency.txt': 'agency_id,agency_name,agency_url,agency_timezone\nrail,Test Rail,https://example.org,Europe/Brussels\n',
    'routes.txt': 'route_id,agency_id,route_short_name,route_type\nrail-route,rail,R,2\nbus-route,rail,B,3\n',
    'trips.txt': 'route_id,service_id,trip_id,trip_headsign\nrail-route,daily,day,Central\nrail-route,daily,overnight,Central\nrail-route,daily,edge,Central\nbus-route,daily,bus,Bus Stop\n',
    'stops.txt': '\uFEFFstop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\nstation-A,"Zürich, Central",50.0,4.0,1,\nA:1,Zürich Platform,50.0,4.0,0,station-A\nstation-B,Beta,50.1,4.1,1,\nB:2,Beta Platform,50.1,4.1,0,station-B\nbus-stop,Bus Stop,50.2,4.2,0,\n',
    'stop_times.txt': 'trip_id,arrival_time,departure_time,stop_id,stop_sequence\nday,10:00:00,10:00:00,A:1,0\nday,10:20:00,10:20:00,B:2,1\novernight,25:30:00,25:30:00,A:1,0\novernight,25:50:00,25:50:00,B:2,1\nedge,22:00:00,22:00:00,A:1,0\nedge,22:10:00,22:10:00,B:2,1\nbus,08:00:00,08:00:00,A:1,0\nbus,08:20:00,08:20:00,bus-stop,1\n',
    'calendar.txt': 'service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\ndaily,1,1,1,1,1,1,1,20260101,20261231\n',
    'calendar_dates.txt': 'service_id,date,exception_type\n',
    'transfers.txt': 'from_stop_id,to_stop_id,transfer_type,min_transfer_time\nstation-A,A:1,2,120\nA:1,bus-stop,2,60\n',
  };
  change(files);
  return zipSync(Object.fromEntries(Object.entries(files).map(([name, value]) => [`feed/${name}`, strToU8(value)])), { level: 0 });
}

test('registry accepts only public feeds with unique IDs and explicit attribution', async () => {
  const current = await readJson(new URL('../../../datasets/networks.json', import.meta.url));
  validateRegistry(current);
  assert.throws(() => validateRegistry(registry([NETWORK, NETWORK])), /duplicate network/);
  assert.throws(() => validateRegistry(registry([{ ...NETWORK, headers: { Authorization: 'key' } }])), /Authenticated/);
  assert.throws(() => validateRegistry(registry([{ ...NETWORK, gtfs: 'https://example.org/live?api_key=secret' }])), /public HTTPS/);
  assert.throws(() => validateRegistry(registry([{ ...NETWORK, regions: 0 }])), /region count/);
});

test('service calendars apply removed days and exception-only services', () => {
  const calendar = [{ service_id: 'weekly', start_date: '20261101', end_date: '20261130', saturday: '1' }];
  const exceptions = [{ service_id: 'weekly', date: '20261128', exception_type: '2' },
    { service_id: 'extra', date: '20261128', exception_type: '1' }];
  assert.deepEqual([...activeServiceIds(calendar, exceptions, '20261128', '20261129')], ['extra']);
  assert.equal(localDate(new Date('2026-03-28T23:30:00Z'), 'Europe/Brussels'), '20260329');
  assert.equal(localDate(new Date('2026-10-24T22:30:00Z'), 'Europe/Brussels'), '20261025');
});

test('archive extraction rejects traversal and duplicate GTFS members', async t => {
  const directory = await mkdtemp(path.join(os.tmpdir(), 'traindown-zip-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  for (const [name, files, pattern] of [
    ['traversal', { '../agency.txt': strToU8('bad') }, /Unsafe/],
    ['duplicate', { 'one/agency.txt': strToU8('a'), 'two/agency.txt': strToU8('b') }, /Duplicate/],
  ]) {
    const archive = path.join(directory, `${name}.zip`);
    await writeFile(archive, zipSync(files));
    await assert.rejects(extractGtfs(archive, path.join(directory, name)), pattern);
  }
});

test('downloader requests gzip and streams a bounded response', async t => {
  const directory = await mkdtemp(path.join(os.tmpdir(), 'traindown-fetch-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const file = path.join(directory, 'download.zip');
  await download('https://example.org/feed', file, { fetcher: async (url, options) => {
    assert.equal(options.headers['Accept-Encoding'], 'gzip');
    assert(options.signal);
    return new Response('GTFS fixture');
  } });
  assert.equal(await readFile(file, 'utf8'), 'GTFS fixture');
  await assert.rejects(download('https://example.org/feed', file, { maxBytes: 3,
    fetcher: async () => new Response('oversized') }), /exceeds/);
  assert(!(await readdir(directory)).some(name => name.endsWith('.part')));
});

test('real gtfs2lc conversion publishes 75 hours and all modes, preserves overnight trips, and recovers from failed refreshes', { timeout: 60000 }, async t => {
  const directory = await mkdtemp(path.join(os.tmpdir(), 'traindown-publisher-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const archives = path.join(directory, 'archives');
  await mkdir(archives);
  const archive = path.join(archives, `${NETWORK.id}.zip`);
  const bytes = fixtureZip();
  await writeFile(archive, bytes);
  const missing = { ...NETWORK, id: 'missing-rail', sourceId: 'test.missing' };
  const out = path.join(directory, 'first-site');
  const settings = { registry: registry([EXTERNAL, NETWORK, missing]), baseUrl: 'https://example.org/custom/project/',
    now: NOW, archives };
  const result = await buildSite({ ...settings, out, work: path.join(directory, 'first-work') });
  assert.deepEqual(result.networks.map(network => network.status), ['external', 'ready', 'unavailable']);
  assert.equal(result.networks[0].manifest, EXTERNAL.manifest);
  assert.equal(result.windowEnd, '2026-12-01T00:00:00.000Z');
  assert.deepEqual(await readFile(archive), Buffer.from(bytes), 'the source archive stays unchanged');
  const prefix = '/custom/project/test-rail';
  const networkDirectory = path.join(out, NETWORK.id);
  const report = await validateRelease(networkDirectory, prefix, { windowStart: new Date(result.windowStart), windowEnd: new Date(result.windowEnd) });
  assert.equal(report.routes, 2);
  assert.equal(report.stops, 5);
  assert.equal(report.trips, 4);
  assert.equal(report.transfers, 2);
  assert.equal(report.connections, 13);
  assert(report.manifest.connections.pages.every(page => page.region && page.arrivalRegions.length), 'connections are partitioned by region');
  const sources = await readJson(path.join(out, 'sources.json'));
  assert.deepEqual(sources.sources.map(source => source.id), ['be-sncb', 'test-rail']);
  assert(!await statExists(path.join(out, 'be-sncb')), 'Belgium is linked rather than copied');
  const stationList = await readJson(releasePath(networkDirectory, result.networks[1].stations, prefix));
  assert.deepEqual(stationList.stations.map(station => station.name), ['Beta', 'Bus Stop', 'Zürich, Central']);
  assert(stationList.stations.every(station => station.id.startsWith('https://example.org/id/test.rail/stops/')));
  let hasPreviousDay = false, atStart = false;
  for (const page of report.manifest.connections.pages) {
    const table = tableFromIPC(await readFile(releasePath(networkDirectory, page['@id'], prefix)));
    for (const row of table) {
      if (row.serviceDate === 20261127) hasPreviousDay = true;
      const departure = page.epochSeconds + row.departureTimeOffset;
      if (departure === Date.parse(result.windowStart) / 1000) atStart = true;
      assert.match(row.iri, /^https:\/\/example\.org\/id\/c\/[A-Za-z0-9_-]{22}$/);
      assert(departure >= Date.parse(result.windowStart) / 1000 && departure < Date.parse(result.windowEnd) / 1000);
    }
  }
  assert(atStart, 'the start boundary is inclusive');
  assert(hasPreviousDay, 'an overnight train from the previous service day survives');
  assert.equal(result.windowStart, '2026-11-27T21:00:00.000Z');
  assert(!report.manifest.realtime?.length, 'static exports advertise no realtime feed');

  const updatedOut = path.join(directory, 'updated-site');
  const updated = await buildSite({ ...settings, now: '2026-11-29T00:00:00Z', previous: out,
    out: updatedOut, work: path.join(directory, 'updated-work') });
  assert.equal(updated.networks[1].status, 'ready');
  assert.notEqual(updated.networks[1].releaseId, result.networks[1].releaseId);
  assert.equal((await readdir(path.join(updatedOut, NETWORK.id, 'releases'))).length, 2, 'one preceding unexpired release survives');

  const boundedOut = path.join(directory, 'bounded-site');
  const bounded = await buildSite({ ...settings, now: '2026-11-29T00:00:00Z', previous: out,
    maxBytes: result.bytes + 2000, out: boundedOut, work: path.join(directory, 'bounded-work') });
  assert(bounded.bytes <= result.bytes + 2000);
  assert.equal((await readdir(path.join(boundedOut, NETWORK.id, 'releases'))).length, 1, 'optional preceding release is removed to meet the site budget');

  // A failed update uses an unexpired, validated snapshot without relabelling it fresh.
  const retained = await buildSite({ ...settings, now: '2026-11-29T00:00:00Z', archives: path.join(directory, 'missing-archives'),
    previous: out, out: path.join(directory, 'retained-site'), work: path.join(directory, 'retained-work') });
  assert.equal(retained.networks[1].status, 'retained');
  assert.equal(retained.networks[1].releaseId, result.networks[1].releaseId);
  assert.equal(retained.networks[1].generatedAt, result.networks[1].generatedAt);
  assert.equal(retained.networks[1].coverageEnd, result.networks[1].coverageEnd);
  await assert.rejects(buildSite({ ...settings, now: '2026-12-01T12:00:00Z', archives: path.join(directory, 'missing-archives'),
    previous: out, out: path.join(directory, 'expired-site'), work: path.join(directory, 'expired-work') }), /No usable generated datasets/);
  await assert.rejects(buildSite({ ...settings, out: directory, work: path.join(directory, 'nested-work') }), /overlap|contain input/);
});

test('75-hour exports keep exact UTC bounds across both daylight-saving transitions', { timeout: 60000 }, async t => {
  const directory = await mkdtemp(path.join(os.tmpdir(), 'traindown-dst-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const archives = path.join(directory, 'archives');
  await mkdir(archives);
  await writeFile(path.join(archives, `${NETWORK.id}.zip`), fixtureZip());
  for (const [name, now] of [['spring', '2026-03-28T23:00:00Z'], ['autumn', '2026-10-24T22:00:00Z']]) {
    const out = path.join(directory, `${name}-site`);
    const result = await buildSite({ registry: registry([NETWORK]), baseUrl: 'https://example.org/project/', now, archives,
      out, work: path.join(directory, `${name}-work`) });
    assert.equal(Date.parse(result.windowEnd) - Date.parse(result.windowStart), 75 * 3600000);
    await validateRelease(path.join(out, NETWORK.id), '/project/test-rail', {
      windowStart: new Date(result.windowStart), windowEnd: new Date(result.windowEnd),
    });
    assert(result.networks[0].counts.connections > 0);
  }
});

async function statExists(file) {
  try { await readFile(path.join(file, 'manifest.jsonld')); return true; } catch (error) { if (error.code === 'ENOENT') return false; throw error; }
}


test('service-day merging matches a single conversion, including calendar-dependent in-seat transfers and stable connection IDs', { timeout: 60000 }, async t => {
  const directory = await mkdtemp(path.join(os.tmpdir(), 'multimodal-batches-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const archives = path.join(directory, 'archives');
  await mkdir(archives);
  await writeFile(path.join(archives, `${NETWORK.id}.zip`), fixtureZip(files => {
    files['trips.txt'] = files['trips.txt'].replace('trip_headsign\n', 'trip_headsign,block_id\n')
      .replace('day,Central\n', 'day,Central,vehicle\n') + 'rail-route,weekday,return,Central,vehicle\n';
    files['calendar.txt'] += 'weekday,1,1,1,1,1,0,0,20260101,20261231\n';
    files['stop_times.txt'] += 'return,10:25:00,10:25:00,B:2,0\nreturn,10:40:00,10:40:00,A:1,1\n';
  }));
  const reports = [];
  for (const [label, network] of [['batched', NETWORK], ['whole', { ...NETWORK, serviceDaysPerBatch: undefined }]]) {
    const out = path.join(directory, label);
    await buildSite({ registry: registry([network]), baseUrl: 'https://example.org/project/', now: NOW, archives,
      out, work: path.join(directory, `${label}-work`) });
    const networkDirectory = path.join(out, NETWORK.id), prefix = '/project/test-rail';
    const report = await validateRelease(networkDirectory, prefix);
    const rows = [];
    for (const page of report.manifest.connections.pages) {
      const table = tableFromIPC(await readFile(releasePath(networkDirectory, page['@id'], prefix)));
      for (const row of table) rows.push([row.iri, row.tripIdx, row.serviceDate, row.stopSequence]);
    }
    const transfers = tableFromIPC(await readFile(releasePath(networkDirectory, report.manifest.transfers, prefix)));
    assert(Array.from(transfers).some(row => row.transferType === 4), 'weekday block produces an in-seat transfer');
    reports.push({ connections: rows.sort(), transfers: Array.from(transfers, row => JSON.stringify(row.toJSON())).sort() });
  }
  assert.deepEqual(reports[0], reports[1]);
});


test('international horizons clamp month ends and preserve the local 75-hour window', () => {
  const now = new Date('2027-01-31T12:34:56Z');
  assert.equal(networkWindow({ futureMonths: 1 }, now).windowEnd.toISOString(), '2027-02-28T12:34:56.000Z');
  assert.equal(networkWindow({ futureMonths: 6 }, now).windowEnd.toISOString(), '2027-07-31T12:34:56.000Z');
  assert.equal(networkWindow({}, now).windowEnd - networkWindow({}, now).windowStart, 75 * 3600000);
});

function realtimeSnapshot(tripId = 'day') {
  return bindings.transit_realtime.FeedMessage.encode({ header: { gtfsRealtimeVersion: '2.0', timestamp: Date.parse(NOW) / 1000 },
    entity: [{ id: 'update', tripUpdate: { trip: { tripId }, stopTimeUpdate: [{ stopSequence: 1, stopTimeProperties: { assignedStopId: 'B:3' } }] } }] }).finish();
}

test('realtime snapshots must decode and match static identifiers', () => {
  assert.equal(checkRealtime(realtimeSnapshot(), new Set(['day']), new Set(['B:3'])).matched, 1);
  assert.throws(() => checkRealtime(realtimeSnapshot('wrong'), new Set(['day']), new Set()), /do not match/);
  assert.throws(() => checkRealtime(Buffer.from('<html>error</html>'), new Set(), new Set()));
  const empty = bindings.transit_realtime.FeedMessage.encode({ header: { gtfsRealtimeVersion: '2.0' } }).finish();
  assert.equal(checkRealtime(empty, new Set(), new Set()).matched, 0);
});

test('weekly international pages preserve rows and realtime mappings without inventing six-month coverage', { timeout: 60000 }, async t => {
  const directory = await mkdtemp(path.join(os.tmpdir(), 'multimodal-international-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const archives = path.join(directory, 'archives'), realtimeDir = path.join(directory, 'realtime');
  await mkdir(archives); await mkdir(realtimeDir);
  const network = { ...NETWORK, id: 'international', sourceId: 'eu.fixture', regions: 1, futureMonths: 6,
    pageDays: 7, serviceDaysPerBatch: undefined, excludeInvalidCalls: true, tripUpdates: 'https://example.org/live.pb' };
  await writeFile(path.join(archives, 'international.zip'), fixtureZip(files => {
    files['trips.txt'] += 'rail-route,daily,bad,Invalid\n';
    files['stop_times.txt'] += 'bad,10:00:00,09:57:00,A:1,0\nbad,10:20:00,10:20:00,B:2,1\n';
    files['stops.txt'] += 'B:3,Alternative platform,50.1,4.1,0,station-B\n';
  }));
  await writeFile(path.join(realtimeDir, 'international.pb'), realtimeSnapshot());
  const exports = [];
  for (const [label, configured] of [['weekly', network], ['original', { ...network, pageDays: undefined }]]) {
    const out = path.join(directory, label);
    const result = await buildSite({ registry: registry([configured]), baseUrl: 'https://example.org/project/', now: NOW, archives, realtimeDir,
      out, work: path.join(directory, `${label}-work`) });
    const entry = result.networks[0];
    assert.equal(entry.windowEnd, '2027-05-28T00:00:00.000Z');
    assert.equal(entry.excludedTrips, 1);
    assert(Date.parse(entry.coverageEnd) < Date.parse('2027-01-02T00:00:00Z'), 'only the finite source calendar is exported');
    const networkDirectory = path.join(out, network.id), prefix = '/project/international';
    const report = await validateRelease(networkDirectory, prefix, { realtimeUrl: network.tripUpdates });
    assert.equal(report.manifest.realtime[0].tripTemplate, 'https://example.org/id/eu.fixture/trips/{trip_id}');
    const build = await readJson(path.join(networkDirectory, 'releases', entry.releaseId, 'build.json'));
    assert.deepEqual(build.excludedTrips.map(trip => trip.tripId), ['bad']);
    assert.equal(build.realtime.matchedStopReferences, 1, 'alternate static platform is retained for realtime assignments');
    const rows = [];
    for (const page of report.manifest.connections.pages) {
      const table = tableFromIPC(await readFile(releasePath(networkDirectory, page['@id'], prefix)));
      assert(table.numRows <= 50000);
      for (const value of table) {
        const row = value.toJSON();
        row.departureTimeOffset += page.epochSeconds;
        row.arrivalTimeOffset += page.epochSeconds;
        rows.push(JSON.stringify(row));
      }
    }
    exports.push({ rows: rows.sort(), pages: report.pages });
  }
  assert.deepEqual(exports[0].rows, exports[1].rows, 'every connection, identifier and absolute time survives repaging');
  assert(exports[0].pages < exports[1].pages / 5, 'weekly pages reduce small-file downloads');
});
