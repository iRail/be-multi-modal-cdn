import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import path from 'node:path';
import { RecordBatch, Schema, Table, tableFromIPC, tableToIPC, vectorFromArray } from 'apache-arrow';

const require = createRequire(import.meta.url);
const DEFINITIONS = require('gtfs2lc/lib/arrow/definitions.json');
export const readJson = async file => JSON.parse(await readFile(file, 'utf8'));
export const writeJson = (file, value) => writeFile(file, `${JSON.stringify(value, null, 2)}\n`);

export async function sha256File(file) {
  const hash = createHash('sha256');
  for await (const chunk of createReadStream(file)) hash.update(chunk);
  return hash.digest('hex');
}

// Resource paths in generated manifests are origin-relative, including a project Pages prefix.
export function releasePath(directory, reference, prefix) {
  const base = `${prefix.replace(/\/$/, '')}/`;
  if (typeof reference !== 'string' || !reference.startsWith(base)) throw new Error(`Resource outside network: ${reference}`);
  const relative = reference.slice(base.length);
  if (!relative || /[%?#\\]/.test(relative) || relative.split('/').some(part => !part || part === '.' || part === '..')) {
    throw new Error(`Invalid release resource: ${reference}`);
  }
  return path.join(directory, relative);
}

export function withMetadata(table, extra) {
  const schema = new Schema(table.schema.fields, new Map([...table.schema.metadata, ...Object.entries(extra)]));
  return new Table(schema, table.batches.map(batch => new RecordBatch(schema, batch.data)));
}

function assert(condition, message) { if (!condition) throw new Error(message); }
const iso = seconds => new Date(seconds * 1000).toISOString();

export async function readArrow(file, name, releaseId) {
  const bytes = await readFile(file);
  assert(bytes.subarray(0, 6).toString() === 'ARROW1' && bytes.subarray(-6).toString() === 'ARROW1', `Invalid Arrow IPC file: ${file}`);
  const table = tableFromIPC(bytes);
  for (const [key, value] of Object.entries({ dataset: name, schemaVersion: '2-alpha', releaseId })) {
    assert(table.schema.metadata.get(key) === value, `Invalid ${name} ${key}`);
  }
  for (const field of DEFINITIONS[name]) {
    const actual = table.schema.fields.find(candidate => candidate.name === field.name);
    assert(actual && String(actual.type) === field.type && actual.nullable === field.nullable, `Invalid ${name} column ${field.name}`);
  }
  return table;
}

// gtfs2lc 2.5.0 selects service days. Clip its sorted Arrow pages without changing dictionary indices.
// Include arrivals beyond the cutoff when their connection departs inside the requested window.
export async function trimRelease(directory, prefix, windowStart, windowEnd, { connectionBase } = {}) {
  const manifest = await readJson(path.join(directory, 'manifest.jsonld'));
  const stops = await readArrow(releasePath(directory, manifest.stops, prefix), 'stops', manifest.releaseId);
  const regions = stops.getChild('regionIri');
  const start = windowStart.getTime() / 1000, end = windowEnd.getTime() / 1000;
  const pages = [];
  let minimum = Infinity, maximum = -Infinity;
  for (const page of manifest.connections.pages) {
    const file = releasePath(directory, page['@id'], prefix);
    let table = await readArrow(file, 'connections', manifest.releaseId);
    const departures = table.getChild('departureTimeOffset');
    let first = 0, last = table.numRows;
    while (first < last && page.epochSeconds + departures.get(first) < start) first++;
    while (last > first && page.epochSeconds + departures.get(last - 1) >= end) last--;
    if (first === last) { await rm(file); continue; }
    table = table.slice(first, last);
    const min = page.epochSeconds + table.getChild('departureTimeOffset').get(0);
    const max = page.epochSeconds + table.getChild('departureTimeOffset').get(table.numRows - 1);
    const bounds = { minDepartureTime: iso(min), maxDepartureTime: iso(max) };
    if (connectionBase && table.schema.metadata.get('identityProfile') !== 'be-multimodal-connections-v1') {
      // Connection identifiers have no GTFS identifier of their own. Hash the converter's
      // stable logical IRI, never a row index, while preserving all dictionary identities.
      const iris = Array.from(table.getChild('iri'), iri => `${connectionBase}/${createHash('sha256').update(iri).digest().subarray(0, 16).toString('base64url')}`);
      table = new Table(table.schema, Object.fromEntries(table.schema.fields.map(field => [field.name,
        field.name === 'iri' ? vectorFromArray(iris, field.type) : table.getChild(field.name)])));
      table = withMetadata(table, { identityProfile: 'be-multimodal-connections-v1', connectionIdentityBase: connectionBase });
    }
    table = withMetadata(table, bounds);
    await writeFile(file, tableToIPC(table, 'file'));
    const descriptor = { ...page, ...bounds };
    if (page.region) {
      descriptor.arrivalRegions = [...new Set(Array.from(table.getChild('arrivalStopIdx'), index => regions.get(index)))].sort();
    }
    pages.push(descriptor);
    minimum = Math.min(minimum, min);
    maximum = Math.max(maximum, max);
  }
  assert(pages.length, 'No connections depart in the requested window');
  manifest.connections.pages = pages;
  manifest.coverageStart = iso(minimum);
  manifest.coverageEnd = iso(maximum + 1);
  await writeJson(path.join(directory, 'manifest.jsonld'), manifest);
  await writeJson(path.join(directory, 'releases', manifest.releaseId, 'manifest.jsonld'), manifest);
  return manifest;
}

export async function validateRelease(directory, prefix, { windowStart, windowEnd, realtimeUrl } = {}) {
  const manifest = await readJson(path.join(directory, 'manifest.jsonld'));
  assert(manifest['@type'] === 'Timetable' && manifest.schemaVersion === '2-alpha', 'Unsupported LC manifest');
  assert(/^[A-Za-z0-9][A-Za-z0-9_-]*$/.test(manifest.releaseId), 'Invalid release ID');
  assert(manifest['@id'] === `${prefix}/manifest.jsonld`, 'Wrong discovery URL');
  new Intl.DateTimeFormat('en', { timeZone: manifest.timeZone });
  const tables = {};
  for (const name of ['stops', 'routes', 'trips', 'transfers']) {
    assert(manifest[name] === `${prefix}/releases/${manifest.releaseId}/${name}.arrow`, `Wrong ${name} URL`);
    tables[name] = await readArrow(releasePath(directory, manifest[name], prefix), name, manifest.releaseId);
  }
  const index = (value, table, nullable = false) => (nullable && value === null) || (Number.isInteger(value) && value >= 0 && value < tables[table].numRows);
  for (const name of ['stops', 'routes', 'trips']) {
    assert(tables[name].numRows > 0, `Empty ${name} dictionary`);
    const iris = Array.from(tables[name].getChild('iri'));
    assert(new Set(iris).size === iris.length && iris.every(iri => /^https?:\/\//.test(iri)), `Invalid ${name} IRIs`);
  }
  const parents = tables.stops.getChild('parentIdx');
  for (let stop = 0; stop < tables.stops.numRows; stop++) {
    const seen = new Set([stop]);
    let parent = parents.get(stop);
    while (parent !== -1) {
      assert(index(parent, 'stops') && !seen.has(parent), 'Invalid stop hierarchy');
      seen.add(parent);
      parent = parents.get(parent);
    }
  }
  for (const route of tables.trips.getChild('routeIdx')) assert(index(route, 'routes'), 'Invalid trip route');
  for (const row of tables.transfers) {
    for (const [field, table] of [['fromStopIdx', 'stops'], ['toStopIdx', 'stops'], ['fromTripIdx', 'trips'], ['toTripIdx', 'trips'], ['fromRouteIdx', 'routes'], ['toRouteIdx', 'routes']]) {
      assert(index(row[field], table, true), `Invalid transfer ${field}`);
    }
    assert(row.transferType <= 5, 'Invalid transfer type');
  }
  assert(manifest.connections?.['@type'] === 'ConnectionCollection' && manifest.connections.pages.length, 'No connection pages');
  let count = 0, min = Infinity, max = -Infinity;
  const seenPages = new Set();
  for (const page of manifest.connections.pages) {
    assert(!seenPages.has(page['@id']), 'Duplicate page');
    seenPages.add(page['@id']);
    assert(page['@id'].startsWith(`${prefix}/releases/${manifest.releaseId}/connections/`), 'Page outside release');
    const table = await readArrow(releasePath(directory, page['@id'], prefix), 'connections', manifest.releaseId);
    assert(table.numRows > 0 && Number.isSafeInteger(page.epochSeconds), 'Empty page or invalid epoch');
    assert(Number(table.schema.metadata.get('epochSeconds')) === page.epochSeconds, 'Page epoch mismatch');
    let previous = -Infinity;
    const columns = Object.fromEntries(['departureStopIdx', 'arrivalStopIdx', 'tripIdx', 'departureTimeOffset', 'arrivalTimeOffset'].map(name => [name, table.getChild(name)]));
    for (let i = 0; i < table.numRows; i++) {
      const departure = page.epochSeconds + columns.departureTimeOffset.get(i);
      const arrival = page.epochSeconds + columns.arrivalTimeOffset.get(i);
      assert(departure >= previous && arrival >= departure, 'Unsorted or invalid connection times');
      assert(!windowStart || departure >= windowStart.getTime() / 1000, 'Connection before window');
      assert(!windowEnd || departure < windowEnd.getTime() / 1000, 'Connection after window');
      assert(index(columns.departureStopIdx.get(i), 'stops') && index(columns.arrivalStopIdx.get(i), 'stops') && index(columns.tripIdx.get(i), 'trips'), 'Invalid connection dictionary index');
      previous = departure;
    }
    if (page.region) {
      const regions = tables.stops.getChild('regionIri');
      assert(Array.from(columns.departureStopIdx, i => regions.get(i)).every(region => region === page.region), 'Page departure region mismatch');
      const arrivals = [...new Set(Array.from(columns.arrivalStopIdx, i => regions.get(i)))].sort();
      assert(JSON.stringify(page.arrivalRegions) === JSON.stringify(arrivals), 'Page arrival regions mismatch');
    }
    const first = page.epochSeconds + columns.departureTimeOffset.get(0);
    const last = previous;
    assert(page.minDepartureTime === iso(first) && page.maxDepartureTime === iso(last), 'Page bounds mismatch');
    assert(table.schema.metadata.get('minDepartureTime') === iso(first) && table.schema.metadata.get('maxDepartureTime') === iso(last), 'Arrow page bounds mismatch');
    min = Math.min(min, first); max = Math.max(max, last); count += table.numRows;
  }
  assert(manifest.coverageStart === iso(min) && manifest.coverageEnd === iso(max + 1), 'Coverage bounds mismatch');
  if (manifest.realtime !== undefined) {
    assert(Array.isArray(manifest.realtime), 'Invalid realtime descriptor');
    for (const feed of manifest.realtime) {
      assert(feed['@type'] === 'GtfsRealtimeFeed' && /^https:\/\//.test(feed['@id']), 'Invalid realtime feed URL');
      for (const [kind, name] of [['trip', 'trips'], ['stop', 'stops'], ['route', 'routes']]) {
        const template = feed[`${kind}Template`];
        const placeholder = `{${kind}_id}`;
        assert(typeof template === 'string' && template.endsWith(placeholder), 'Missing realtime identifier mapping');
        const base = template.slice(0, -placeholder.length);
        assert(Array.from(tables[name].getChild('iri')).every(iri => iri.startsWith(base)), 'Realtime identity namespace differs from dictionary');
      }
    }
  }
  if (realtimeUrl) assert(manifest.realtime?.some(feed => feed['@id'] === realtimeUrl), 'Missing requested realtime feed');
  const immutable = await readJson(path.join(directory, 'releases', manifest.releaseId, 'manifest.jsonld'));
  assert(JSON.stringify(immutable) === JSON.stringify(manifest), 'Discovery differs from immutable manifest');
  return { manifest, connections: count, pages: seenPages.size,
    ...Object.fromEntries(Object.entries(tables).map(([name, table]) => [name, table.numRows])) };
}

export async function writeStations(directory, prefix, manifest) {
  const stops = await readArrow(releasePath(directory, manifest.stops, prefix), 'stops', manifest.releaseId);
  const stations = [];
  for (const row of stops) {
    if (row.parentIdx !== -1 || !row.name) continue;
    stations.push({ id: row.iri, name: row.name, latitude: row.lat, longitude: row.lon });
  }
  stations.sort((a, b) => a.name.localeCompare(b.name, 'en') || a.id.localeCompare(b.id, 'en'));
  const reference = `${prefix}/releases/${manifest.releaseId}/stations.json`;
  await writeJson(releasePath(directory, reference, prefix), { releaseId: manifest.releaseId, stations });
  return reference;
}

// Sparse international services fit a week in a small page. Keep the 50,000-row
// limit and the same schema; epochs are UTC Mondays and offsets are rebased.
export async function repageRelease(directory, prefix, pageDays) {
  const manifest = await readJson(path.join(directory, 'manifest.jsonld'));
  const original = manifest.connections.pages;
  const span = pageDays * 86400, anchor = pageDays === 7 ? 4 * 86400 : 0;
  const bucket = seconds => Math.floor((seconds - anchor) / span) * span + anchor;
  const groups = new Map();
  for (const page of original) {
    const epoch = bucket(Date.parse(page.minDepartureTime) / 1000);
    assert(bucket(Date.parse(page.maxDepartureTime) / 1000) === epoch, 'Input page crosses a repaging boundary');
    const key = `${page.region ?? ''}|${epoch}`;
    if (!groups.has(key)) groups.set(key, { epoch, region: page.region, pages: [] });
    groups.get(key).pages.push(page);
  }
  const stops = await readArrow(releasePath(directory, manifest.stops, prefix), 'stops', manifest.releaseId);
  const regions = stops.getChild('regionIri');
  const pages = [], published = new Set();
  let groupIndex = 0;
  for (const group of [...groups.values()].sort((a, b) => a.epoch - b.epoch || String(a.region).localeCompare(String(b.region)))) {
    let schema;
    const rows = [];
    for (const page of group.pages) {
      const table = await readArrow(releasePath(directory, page['@id'], prefix), 'connections', manifest.releaseId);
      schema ??= table.schema;
      for (const value of table) {
        const row = value.toJSON();
        row.departureTimeOffset += page.epochSeconds - group.epoch;
        row.arrivalTimeOffset += page.epochSeconds - group.epoch;
        assert(row.departureTimeOffset >= 0 && row.arrivalTimeOffset <= 0xffffffff, 'Repaged offset exceeds UInt32');
        rows.push(row);
      }
      assert(rows.length <= 1_000_000, 'Weekly page group is too large; increase spatial regions or use daily pages');
    }
    rows.sort((a, b) => a.departureTimeOffset - b.departureTimeOffset || a.tripIdx - b.tripIdx || a.serviceDate - b.serviceDate || a.stopSequence - b.stopSequence);
    for (let first = 0; first < rows.length; first += 50000) {
      const chunk = rows.slice(first, first + 50000);
      const bounds = { minDepartureTime: iso(group.epoch + chunk[0].departureTimeOffset), maxDepartureTime: iso(group.epoch + chunk.at(-1).departureTimeOffset) };
      let table = new Table(schema, Object.fromEntries(schema.fields.map(field => [field.name, vectorFromArray(chunk.map(row => row[field.name]), field.type)])));
      table = withMetadata(table, { ...bounds, epochSeconds: String(group.epoch) });
      const reference = `${prefix}/releases/${manifest.releaseId}/connections/compacted/${groupIndex}/${first / 50000}.arrow`;
      const file = releasePath(directory, reference, prefix);
      await mkdir(path.dirname(file), { recursive: true });
      await writeFile(file, tableToIPC(table, 'file'));
      published.add(file);
      const descriptor = { ...group.pages[0], '@id': reference, epochSeconds: group.epoch, ...bounds };
      if (group.region) descriptor.arrivalRegions = [...new Set(chunk.map(row => regions.get(row.arrivalStopIdx)))].sort();
      pages.push(descriptor);
    }
    groupIndex++;
  }
  manifest.connections.pages = pages;
  await writeJson(path.join(directory, 'manifest.jsonld'), manifest);
  await writeJson(path.join(directory, 'releases', manifest.releaseId, 'manifest.jsonld'), manifest);
  for (const page of original) {
    const file = releasePath(directory, page['@id'], prefix);
    if (!published.has(file)) await rm(file);
  }
}
