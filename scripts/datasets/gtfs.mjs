// Reduce a disposable GTFS copy to scheduled services, preserving all transport modes and raw identifiers.
import { createReadStream, createWriteStream } from 'node:fs';
import { mkdir, readFile, rename, rm, stat } from 'node:fs/promises';
import path from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { format, parse } from 'fast-csv';
import unzipper from 'unzipper';

const FILES = new Set(['agency.txt', 'stops.txt', 'routes.txt', 'trips.txt', 'stop_times.txt',
  'calendar.txt', 'calendar_dates.txt', 'transfers.txt', 'frequencies.txt', 'pathways.txt', 'feed_info.txt']);
const REQUIRED = ['agency.txt', 'stops.txt', 'routes.txt', 'trips.txt', 'stop_times.txt'];

export async function extractGtfs(archive, directory) {
  await mkdir(directory, { recursive: true });
  const zip = await unzipper.Open.file(archive);
  const seen = new Set();
  let bytes = 0;
  for (const entry of zip.files) {
    if (entry.type === 'Directory') continue;
    const parts = entry.path.replaceAll('\\', '/').split('/');
    if (parts.some(part => part === '..') || parts[0] === '') throw new Error('Unsafe GTFS archive path');
    const name = parts.at(-1);
    if (!FILES.has(name)) continue;
    if (seen.has(name)) throw new Error(`Duplicate GTFS archive member: ${name}`);
    seen.add(name);
    bytes += entry.uncompressedSize;
    if (bytes > 8 * 1024 ** 3) throw new Error('Extracted GTFS exceeds 8 GiB');
    await pipeline(entry.stream(), createWriteStream(path.join(directory, name)));
  }
  for (const name of REQUIRED) if (!seen.has(name)) throw new Error(`GTFS archive lacks ${name}`);
  if (!seen.has('calendar.txt') && !seen.has('calendar_dates.txt')) throw new Error('GTFS has no service calendar');
}

export async function* csvRows(file) {
  try { await stat(file); } catch (error) { if (error.code === 'ENOENT') return; throw error; }
  const input = createReadStream(file);
  const parser = parse({ headers: headers => headers.map(header => header.replace(/^\uFEFF/, '')), ignoreEmpty: true });
  input.on('error', error => parser.destroy(error));
  input.pipe(parser);
  try { yield* parser; } finally { input.destroy(); parser.destroy(); }
}

export async function writeCsv(file, rows) {
  await pipeline(Readable.from(rows), format({ headers: true }), createWriteStream(file));
}

async function filterCsv(file, keep) {
  async function* filtered() {
    for await (const row of csvRows(file)) if (keep(row)) yield row;
  }
  const temporary = `${file}.filtered`;
  await writeCsv(temporary, filtered());
  await rename(temporary, file);
}

export function localDate(instant, timeZone) {
  const parts = new Intl.DateTimeFormat('en', { timeZone, year: 'numeric', month: '2-digit', day: '2-digit' })
    .formatToParts(instant);
  return ['year', 'month', 'day'].map(type => parts.find(part => part.type === type).value).join('');
}

export function addDays(day, count) {
  const date = new Date(`${day.slice(0, 4)}-${day.slice(4, 6)}-${day.slice(6, 8)}T12:00:00Z`);
  date.setUTCDate(date.getUTCDate() + count);
  return date.toISOString().slice(0, 10).replaceAll('-', '');
}

const WEEKDAYS = ['sunday', 'monday', 'tuesday', 'wednesday', 'thursday', 'friday', 'saturday'];

export function activeServiceIds(calendar, exceptions, first, last) {
  const days = new Map();
  for (let day = first; day <= last; day = addDays(day, 1)) days.set(day, new Set());
  for (const row of calendar) {
    for (const [day, active] of days) {
      const weekday = new Date(`${day.slice(0, 4)}-${day.slice(4, 6)}-${day.slice(6, 8)}T12:00:00Z`).getUTCDay();
      if (day >= row.start_date && day <= row.end_date && row[WEEKDAYS[weekday]] === '1') active.add(row.service_id);
    }
  }
  for (const row of exceptions) {
    const active = days.get(row.date);
    if (!active) continue;
    if (row.exception_type === '1') active.add(row.service_id);
    else if (row.exception_type === '2') active.delete(row.service_id);
    else throw new Error(`Invalid calendar exception: ${row.exception_type}`);
  }
  return new Set([...days.values()].flatMap(active => [...active]));
}

function gtfsSeconds(value) {
  if (!value) return 0; // The converter rejects unsupported untimed calls later.
  const match = /^(\d+):([0-5]\d):([0-5]\d)$/.exec(value);
  if (!match) throw new Error(`Invalid GTFS time: ${value}`);
  return Number(match[1]) * 3600 + Number(match[2]) * 60 + Number(match[3]);
}

export async function prepareGtfs(directory, network, windowStart, windowEnd) {
  const file = name => path.join(directory, `${name}.txt`);
  const feedRoutes = new Map();
  for await (const row of csvRows(file('routes'))) feedRoutes.set(row.route_id, row);
  const feedTrips = new Map();
  for await (const row of csvRows(file('trips'))) if (feedRoutes.has(row.route_id)) feedTrips.set(row.trip_id, row);
  if (!feedTrips.size) throw new Error('No trips in this feed');

  // Scan once to retain calls and discover how far overnight service times extend.
  // Deriving the lookback avoids assuming that all GTFS times are below 24:00 or 48:00.
  let maxSeconds = 0;
  const invalidTrips = new Map();
  await filterCsv(file('stop_times'), row => {
    if (!feedTrips.has(row.trip_id)) return false;
    const arrival = gtfsSeconds(row.arrival_time), departure = gtfsSeconds(row.departure_time);
    maxSeconds = Math.max(maxSeconds, arrival, departure);
    if (network.excludeInvalidCalls && row.arrival_time && row.departure_time && departure < arrival) {
      if (!invalidTrips.has(row.trip_id)) invalidTrips.set(row.trip_id, []);
      invalidTrips.get(row.trip_id).push({ reason: 'departure before arrival at a call', stopId: row.stop_id,
        stopSequence: row.stop_sequence, arrivalTime: row.arrival_time, departureTime: row.departure_time });
    }
    return true;
  });
  const startDate = addDays(localDate(windowStart, network.timeZone), -Math.max(1, Math.ceil(maxSeconds / 86400)));
  const endDate = localDate(windowEnd, network.timeZone);
  const calendar = [], exceptions = [];
  for await (const row of csvRows(file('calendar'))) calendar.push(row);
  for await (const row of csvRows(file('calendar_dates'))) exceptions.push(row);
  const active = activeServiceIds(calendar, exceptions, startDate, endDate);
  const trips = new Map([...feedTrips].filter(([, trip]) => active.has(trip.service_id) && !invalidTrips.has(trip.trip_id)));
  if (!trips.size) throw new Error('No scheduled trips cover the requested window');
  const usedRoutes = new Set([...trips.values()].map(trip => trip.route_id));
  const routes = new Map([...feedRoutes].filter(([id]) => usedRoutes.has(id)));
  const services = new Set([...trips.values()].map(trip => trip.service_id));
  const usedStops = new Set();
  await filterCsv(file('stop_times'), row => {
    if (!trips.has(row.trip_id)) return false;
    usedStops.add(row.stop_id);
    return true;
  });
  const stops = new Map();
  for await (const row of csvRows(file('stops'))) stops.set(row.stop_id, row);
  for (const id of usedStops) {
    const stop = stops.get(id);
    if (!stop) throw new Error(`Unknown stop: ${id}`);
    if (stop.parent_station) usedStops.add(stop.parent_station);
  }
  // Realtime can assign a different platform than the static calls. Keep other
  // children of served stations so those raw stop IDs can still be resolved.
  if (network.tripUpdates) {
    const children = new Map();
    for (const stop of stops.values()) {
      if (!children.has(stop.parent_station)) children.set(stop.parent_station, []);
      children.get(stop.parent_station).push(stop.stop_id);
    }
    for (const id of usedStops) for (const child of children.get(id) ?? []) usedStops.add(child);
  }
  const agencyIds = new Set([...routes.values()].map(route => route.agency_id || ''));
  const agencies = [];
  for await (const row of csvRows(file('agency'))) agencies.push(row);
  const usedAgencies = agencies.filter(row => agencies.length === 1 || agencyIds.has(row.agency_id || ''));
  if (!usedAgencies.length || usedAgencies.some(row => row.agency_timezone !== network.timeZone)) {
    throw new Error(`Agency timezone differs from configured ${network.timeZone}`);
  }
  await writeCsv(file('agency'), usedAgencies);
  await writeCsv(file('routes'), routes.values());
  await writeCsv(file('trips'), trips.values());
  await writeCsv(file('stops'), [...usedStops].map(id => stops.get(id)));
  await writeCsv(file('calendar'), calendar.filter(row => services.has(row.service_id) && row.start_date <= endDate && row.end_date >= startDate)
    .map(row => ({ ...row, start_date: row.start_date < startDate ? startDate : row.start_date, end_date: row.end_date > endDate ? endDate : row.end_date })));
  await writeCsv(file('calendar_dates'), exceptions.filter(row => services.has(row.service_id) && row.date >= startDate && row.date <= endDate));
  await filterCsv(file('transfers'), row =>
    ['from_stop_id', 'to_stop_id'].every(key => !row[key] || usedStops.has(row[key])) &&
    ['from_route_id', 'to_route_id'].every(key => !row[key] || routes.has(row[key])) &&
    ['from_trip_id', 'to_trip_id'].every(key => !row[key] || trips.has(row[key])));
  await filterCsv(file('frequencies'), row => trips.has(row.trip_id));
  await filterCsv(file('pathways'), row => usedStops.has(row.from_stop_id) && usedStops.has(row.to_stop_id));
  // These features cannot silently be discarded: gtfs2lc rejects them when relevant.
  for (const name of ['frequencies', 'pathways']) {
    for await (const row of csvRows(file(name))) throw new Error(`Unsupported ${name}.txt: ${Object.values(row)[0]}`);
    await rm(file(name), { force: true });
  }
  const feedInfo = await readFile(file('feed_info'), 'utf8').catch(() => null);
  return { startDate, endDate, trips: trips.size, routes: routes.size, stops: usedStops.size,
    maxServiceSeconds: maxSeconds, feedInfo,
    excludedTrips: [...invalidTrips].filter(([id]) => active.has(feedTrips.get(id).service_id)).map(([tripId, calls]) => ({ tripId, calls })),
    ...(network.tripUpdates ? { tripIds: new Set(trips.keys()), stopIds: usedStops } : {}) };
}
