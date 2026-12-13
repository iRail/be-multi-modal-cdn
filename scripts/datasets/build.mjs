import { spawn } from 'node:child_process';
import { appendFile, cp, mkdir, readFile, readdir, rename, rm, stat, writeFile } from 'node:fs/promises';
import { createWriteStream } from 'node:fs';
import { createRequire } from 'node:module';
import os from 'node:os';
import path from 'node:path';
import { Readable, Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { parseArgs } from 'node:util';
import { fileURLToPath, pathToFileURL } from 'node:url';
import bindings from 'gtfs-realtime-bindings';
import { Table, tableToIPC, vectorFromArray } from 'apache-arrow';
import { addDays, extractGtfs, prepareGtfs } from './gtfs.mjs';
import { readArrow, readJson, releasePath, sha256File, trimRelease, repageRelease, validateRelease, withMetadata, writeJson, writeStations } from './release.mjs';

const require = createRequire(import.meta.url);
const ROOT = fileURLToPath(new URL('../../', import.meta.url));
const converter = require('gtfs2lc/package.json');
const { serviceEpoch } = require('gtfs2lc/lib/arrow/time.js');
const CONVERTER_CLI = path.join(path.dirname(require.resolve('gtfs2lc/package.json')), 'bin/gtfs2lc.js');
const USER_AGENT = 'Belgian multimodal datasets (+https://github.com/iRail/be-multi-modal-cdn)';
export function networkWindow(network, requested) {
  const now = new Date(Math.floor(requested.getTime() / 1000) * 1000);
  const windowStart = new Date(now.getTime() - 3 * 3600000);
  let windowEnd = new Date(now.getTime() + 72 * 3600000);
  if (network.futureMonths) {
    windowEnd = new Date(now);
    windowEnd.setUTCDate(1);
    windowEnd.setUTCMonth(windowEnd.getUTCMonth() + network.futureMonths);
    const last = new Date(Date.UTC(windowEnd.getUTCFullYear(), windowEnd.getUTCMonth() + 1, 0)).getUTCDate();
    windowEnd.setUTCDate(Math.min(now.getUTCDate(), last));
  }
  return { windowStart, windowEnd };
}

export function checkRealtime(bytes, tripIds, stopIds) {
  const feed = bindings.transit_realtime.FeedMessage.decode(bytes);
  if (!feed.header?.gtfsRealtimeVersion) throw new Error('Invalid GTFS-RT header');
  const updates = (feed.entity ?? []).filter(entity => entity.tripUpdate).map(entity => entity.tripUpdate);
  const matched = updates.filter(update => tripIds.has(update.trip?.tripId)).length;
  if (updates.length && !matched) throw new Error('GTFS-RT trip IDs do not match the retained timetable');
  const stopReferences = updates.flatMap(update => (update.stopTimeUpdate ?? []).flatMap(stop =>
    [stop.stopId, stop.stopTimeProperties?.assignedStopId].filter(Boolean)));
  return { updates: updates.length, matched, timestamp: Number(feed.header.timestamp ?? 0),
    stopReferences: stopReferences.length, matchedStopReferences: stopReferences.filter(id => stopIds.has(id)).length,
    note: updates.length ? 'Matching live TripUpdates verified; realtime coverage varies by trip.' : 'No TripUpdates in this snapshot; static identifier matching could not be verified.' };
}

export function validateRegistry(registry) {
  const ids = new Set(), sources = new Set();
  const https = value => {
    const url = new URL(value);
    if (url.protocol !== 'https:' || url.username || url.password || [...url.searchParams.keys()].some(key => /key|token|secret/i.test(key))) {
      throw new Error(`Only public HTTPS endpoints are supported: ${value}`);
    }
  };
  https(registry.identityBase);
  if (registry.connectionIdentityBase) https(registry.connectionIdentityBase);
  if (!Array.isArray(registry.networks) || !registry.networks.length) throw new Error('Empty network registry');
  for (const network of registry.networks) {
    if (!/^[a-z0-9]+(?:-[a-z0-9]+)*$/.test(network.id) || ids.has(network.id)) throw new Error(`Invalid or duplicate network ID: ${network.id}`);
    ids.add(network.id);
    if (!network.name || !/^[A-Z]{2}$/.test(network.country)) throw new Error(`Missing name or country: ${network.id}`);
    https(network.documentation);
    if (network.manifest) { https(network.manifest); continue; }
    if (!/^[a-z0-9]+(?:[.-][a-z0-9]+)*$/.test(network.sourceId) || sources.has(network.sourceId)) throw new Error(`Invalid or duplicate source ID: ${network.sourceId}`);
    sources.add(network.sourceId);
    new Intl.DateTimeFormat('en', { timeZone: network.timeZone });
    for (const key of ['gtfs', 'license']) https(network[key]);
    if (!Number.isInteger(network.regions) || network.regions < 1 || network.regions > 64) throw new Error(`Invalid region count: ${network.id}`);
    if (network.serviceDaysPerBatch !== undefined && network.serviceDaysPerBatch !== 1) throw new Error(`Invalid service-day batch size: ${network.id}`);
    if (network.tripUpdates) https(network.tripUpdates);
    if (network.excludeInvalidCalls !== undefined && typeof network.excludeInvalidCalls !== 'boolean') throw new Error(`Invalid call exclusion policy: ${network.id}`);
    if (network.futureMonths !== undefined && (!Number.isInteger(network.futureMonths) || network.futureMonths < 1 || network.futureMonths > 12)) throw new Error(`Invalid future horizon: ${network.id}`);
    if (network.pageDays !== undefined && ![1, 7].includes(network.pageDays)) throw new Error(`Invalid page span: ${network.id}`);
    if (!network.rights) throw new Error(`Missing attribution: ${network.id}`);
    for (const header of Object.keys(network.headers ?? {})) {
      if (!['digitraffic-user', 'user-agent', 'accept', 'accept-encoding'].includes(header.toLowerCase())) throw new Error(`Authenticated feeds are not supported: ${header}`);
    }
  }
  if (converter.version !== '2.5.0') throw new Error(`Expected gtfs2lc 2.5.0, found ${converter.version}`);
}

export async function download(url, destination, { headers = {}, maxBytes = 1024 ** 3, timeoutMs = 300000, fetcher = fetch } = {}) {
  await mkdir(path.dirname(destination), { recursive: true });
  let lastError;
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const response = await fetcher(url, { headers: { 'User-Agent': USER_AGENT, 'Accept-Encoding': 'gzip', ...headers },
        signal: AbortSignal.timeout(timeoutMs), redirect: 'follow' });
      if (!response.ok || !response.body) {
        await response.body?.cancel();
        throw new Error(`Download returned HTTP ${response.status}: ${url}`);
      }
      let bytes = 0;
      const limit = new Transform({ transform(chunk, encoding, callback) {
        bytes += chunk.length;
        callback(bytes > maxBytes ? new Error(`Download exceeds ${maxBytes} bytes`) : null, chunk);
      } });
      await pipeline(Readable.fromWeb(response.body), limit, createWriteStream(`${destination}.part`));
      if (!bytes) throw new Error('Empty download');
      await rm(destination, { force: true });
      await rename(`${destination}.part`, destination);
      return { bytes, fetchedAt: new Date().toISOString() };
    } catch (error) {
      lastError = error;
      await rm(`${destination}.part`, { force: true });
      if (attempt < 2) await new Promise(resolve => setTimeout(resolve, 1000 * 2 ** attempt));
    }
  }
  throw lastError;
}

function runConverter(args, logFile, timeoutMs = 30 * 60 * 1000) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--max-old-space-size=4096', CONVERTER_CLI, ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
    const log = createWriteStream(logFile, { flags: 'a' });
    let tail = '';
    const keep = chunk => { log.write(chunk); tail = (tail + chunk.toString()).slice(-4000); };
    child.stdout.on('data', keep); child.stderr.on('data', keep);
    let timedOut = false;
    const timer = setTimeout(() => { timedOut = true; child.kill('SIGTERM'); }, timeoutMs);
    child.on('error', error => { clearTimeout(timer); log.end(); reject(error); });
    child.on('close', code => {
      clearTimeout(timer); log.end();
      if (code === 0 && !timedOut) resolve();
      else reject(new Error(`gtfs2lc ${timedOut ? 'timed out' : `exited ${code}`}\n${tail}`));
    });
  });
}

async function sizeOf(directory) {
  let bytes = 0;
  for (const item of await readdir(directory, { withFileTypes: true })) {
    const file = path.join(directory, item.name);
    if (item.isSymbolicLink()) throw new Error(`Symlink in published dataset: ${file}`);
    bytes += item.isDirectory() ? await sizeOf(file) : (await stat(file)).size;
  }
  return bytes;
}

async function previousRelease(previousDirectory, prefix, now) {
  try { await stat(path.join(previousDirectory, 'manifest.jsonld')); }
  catch (error) { if (error.code === 'ENOENT') return null; throw error; }
  const report = await validateRelease(previousDirectory, prefix);
  if (Date.parse(report.manifest.coverageEnd) <= now.getTime()) return null;
  const buildFile = path.join(previousDirectory, 'releases', report.manifest.releaseId, 'build.json');
  const build = await readJson(buildFile);
  const stations = `${prefix}/releases/${report.manifest.releaseId}/stations.json`;
  const list = await readJson(releasePath(previousDirectory, stations, prefix));
  if (list.releaseId !== report.manifest.releaseId || !list.stations.length) throw new Error('Invalid retained station list');
  return { report, build, stations };
}

async function copyPrevious(previousDirectory, directory, manifest) {
  await mkdir(path.join(directory, 'releases'), { recursive: true });
  await cp(path.join(previousDirectory, 'releases', manifest.releaseId), path.join(directory, 'releases', manifest.releaseId), { recursive: true, errorOnExist: true, force: false });
}

// The converter keeps an identity registry in memory. Large bus feeds exceed that
// budget over several service days. Every batch uses the same prepared GTFS, so
// dictionary indices and hub regions must remain identical across batches.
export async function convertByServiceDay({ gtfs, args, log, workspace, directory, prefix, releaseId, prepared, windowStart, windowEnd, timeZone }) {
  const destination = path.join(directory, 'releases', releaseId);
  await mkdir(destination, { recursive: true });
  let manifest, transferSchema;
  const hashes = new Map(), transfers = new Map(), derivations = [];
  const pages = [];
  for (let day = prepared.startDate; day <= prepared.endDate; day = addDays(day, 1)) {
    if (windowStart && windowEnd && Number.isFinite(prepared.maxServiceSeconds)) {
      const epoch = serviceEpoch(day, timeZone);
      if (epoch + prepared.maxServiceSeconds < windowStart.getTime() / 1000 || epoch >= windowEnd.getTime() / 1000) continue;
    }
    const batch = path.join(workspace, `service-${day}`);
    console.log(`Converting service day ${day}`);
    try {
      await runConverter([gtfs, ...args, '--start-date', day, '--end-date', day, '--output', batch], log);
    } catch (error) {
      if (!error.message.includes('No scheduled connections in the requested horizon')) throw error;
      await rm(batch, { recursive: true, force: true });
      continue;
    }
    const current = await readJson(path.join(batch, 'manifest.jsonld'));
    for (const name of ['stops', 'routes', 'trips']) {
      const file = releasePath(batch, current[name], prefix);
      const hash = await sha256File(file);
      if (hashes.has(name) && hashes.get(name) !== hash) throw new Error(`Service-day ${name} dictionaries differ`);
      if (!hashes.has(name)) {
        hashes.set(name, hash);
        await cp(file, path.join(destination, `${name}.arrow`));
      }
    }
    const table = await readArrow(releasePath(batch, current.transfers, prefix), 'transfers', releaseId);
    transferSchema ??= table.schema;
    derivations.push(JSON.parse(table.schema.metadata.get('inSeatTransferDerivation')));
    for (const row of table) {
      const value = row.toJSON();
      transfers.set(JSON.stringify(value), value);
    }
    const from = `${prefix}/releases/${releaseId}/connections/`;
    await cp(path.join(batch, 'releases', releaseId, 'connections'), path.join(destination, 'connections', `service-${day}`), { recursive: true });
    pages.push(...current.connections.pages.map(page => ({ ...page,
      '@id': page['@id'].replace(from, `${from}service-${day}/`) })));
    manifest ??= current;
    await rm(batch, { recursive: true, force: true });
  }
  if (!manifest) throw new Error('No scheduled connections in the requested horizon');
  const rows = [...transfers.values()];
  let table = new Table(transferSchema, Object.fromEntries(transferSchema.fields.map(field =>
    [field.name, vectorFromArray(rows.map(row => row[field.name]), field.type)])));
  table = withMetadata(table, { inSeatTransferDerivation: JSON.stringify({ batching: 'service-day', batches: derivations }) });
  await writeFile(path.join(destination, 'transfers.arrow'), tableToIPC(table, 'file'));
  manifest.connections.pages = pages;
  await writeJson(path.join(directory, 'manifest.jsonld'), manifest);
  await writeJson(path.join(destination, 'manifest.jsonld'), manifest);
}

async function buildNetwork(network, options) {
  const { out, work, baseUrl, identityBase, windowStart, windowEnd, archives, realtimeDir, connectionIdentityBase } = options;
  const directory = path.join(out, network.id);
  const workspace = path.join(work, network.id);
  const prefix = `${baseUrl.pathname.replace(/\/$/, '')}/${network.id}`;
  await mkdir(workspace, { recursive: true });
  const archive = archives ? path.join(archives, `${network.id}.zip`) : path.join(workspace, 'gtfs.zip');
  if (!archives) await download(network.gtfs, archive, { headers: network.headers });
  const archiveSha256 = await sha256File(archive);
  const gtfs = path.join(workspace, 'gtfs');
  await extractGtfs(archive, gtfs);
  const prepared = await prepareGtfs(gtfs, network, windowStart, windowEnd);
  if (prepared.excludedTrips.length) {
    console.warn(`${network.id}: excluded ${prepared.excludedTrips.length} trips with invalid call times; details are recorded in build.json`);
    if (process.env.GITHUB_ACTIONS === 'true') console.log(`::warning::${network.id}: excluded ${prepared.excludedTrips.length} trips with invalid call times; see build.json`);
  }
  console.log(`${network.id}: converting ${prepared.trips} scheduled trips across ${network.regions} regions`);
  const idBase = identityBase.replace(/\/$/, '');
  const releaseId = `${network.id}-${windowStart.toISOString().replace(/[-:.]/g, '')}-${archiveSha256.slice(0, 12)}`;
  const args = ['--format', 'arrow', '--source-id', network.sourceId, '--id-base', idBase,
    '--release-id', releaseId, '--url-prefix', prefix, '--regions', String(network.regions),
    '--license', network.license, '--rights', network.rights];
  let realtime;
  if (network.tripUpdates) {
    const realtimeFile = realtimeDir ? path.join(realtimeDir, `${network.id}.pb`) : path.join(workspace, 'trip-updates.pb');
    if (!realtimeDir) await download(network.tripUpdates, realtimeFile, { maxBytes: 32 * 1024 ** 2, timeoutMs: 60000 });
    realtime = { url: network.tripUpdates, ...checkRealtime(await readFile(realtimeFile), prepared.tripIds, prepared.stopIds) };
    const templates = Object.fromEntries(['trip', 'stop', 'route'].map(kind => [`${kind}Template`, `${idBase}/${network.sourceId}/${kind}s/{${kind}_id}`]));
    const descriptor = path.join(workspace, 'realtime.json');
    await writeJson(descriptor, [{ '@type': 'GtfsRealtimeFeed', '@id': network.tripUpdates, ...templates }]);
    args.push('--realtime', descriptor);
  }
  const log = path.join(workspace, 'converter.log');
  if (network.serviceDaysPerBatch === 1) {
    await convertByServiceDay({ gtfs, args, log, workspace, directory, prefix, releaseId, prepared, windowStart, windowEnd, timeZone: network.timeZone });
  } else {
    await runConverter([gtfs, ...args, '--start-date', prepared.startDate, '--end-date', prepared.endDate,
      '--output', directory], log);
  }
  const manifest = await trimRelease(directory, prefix, windowStart, windowEnd, { connectionBase: connectionIdentityBase });
  if (network.pageDays) await repageRelease(directory, prefix, network.pageDays);
  const report = await validateRelease(directory, prefix, { windowStart, windowEnd, realtimeUrl: network.tripUpdates });
  const stations = await writeStations(directory, prefix, manifest);
  const build = {
    network: network.id, generatedAt: new Date().toISOString(), windowStart: windowStart.toISOString(), windowEnd: windowEnd.toISOString(),
    converter: { name: 'gtfs2lc', version: converter.version },
    source: { gtfs: network.gtfs, sha256: archiveSha256, bytes: (await stat(archive)).size, documentation: network.documentation,
      license: network.license, rights: network.rights, feedInfo: prepared.feedInfo },
    serviceDays: { start: prepared.startDate, end: prepared.endDate, maxServiceSeconds: prepared.maxServiceSeconds },
    excludedTrips: prepared.excludedTrips,
    realtime, pageDays: network.pageDays ?? null,
    regions: network.regions, serviceDaysPerBatch: network.serviceDaysPerBatch ?? null,
    connectionIdentity: { base: connectionIdentityBase, algorithm: 'SHA-256 truncated to 128 bits, base64url, over the converter connection IRI' },
    counts: Object.fromEntries(['connections', 'pages', 'stops', 'trips', 'routes', 'transfers'].map(key => [key, report[key]])),
  };
  await writeJson(path.join(directory, 'releases', releaseId, 'build.json'), build);
  // Downloaded timetables and converter intermediates never enter the Pages artifact.
  await rm(gtfs, { recursive: true, force: true });
  if (!archives) await rm(archive, { force: true });
  return { manifest, stations, build };
}

export async function buildSite(options = {}) {
  const registry = options.registry ?? await readJson(path.join(ROOT, 'datasets/networks.json'));
  validateRegistry(registry);
  const baseUrl = new URL(options.baseUrl ?? 'https://irail.github.io/be-multi-modal-cdn/');
  if (baseUrl.protocol !== 'https:' || baseUrl.search || baseUrl.hash) throw new Error('base-url must be an HTTPS site URL');
  const out = path.resolve(options.out ?? path.join(ROOT, 'build/datasets-site'));
  const work = path.resolve(options.work ?? path.join(ROOT, 'build/datasets-work'));
  const previous = options.previous ? path.resolve(options.previous) : null;
  const directories = [out, work, previous].filter(Boolean);
  const inside = (root, directory) => {
    const relative = path.relative(root, directory);
    return relative && !relative.startsWith('..') && !path.isAbsolute(relative);
  };
  for (const directory of [out, work]) {
    if (!inside(path.join(ROOT, 'build'), directory) && !inside(os.tmpdir(), directory)) {
      throw new Error('Generated directories must be beneath build/ or the system temporary directory');
    }
    for (const input of [options.archives, options.realtimeDir].filter(Boolean).map(value => path.resolve(value))) {
      if (directory === input || inside(directory, input)) throw new Error('Generated directories must not contain input archives or realtime snapshots');
    }
  }
  for (const directory of directories) {
    const toRoot = path.relative(directory, ROOT);
    if (!toRoot || (!toRoot.startsWith('..') && !path.isAbsolute(toRoot))) throw new Error('Build directory must not contain the repository');
    for (const other of directories.filter(other => other !== directory)) {
      const relative = path.relative(directory, other);
      if (!relative || (!relative.startsWith('..') && !path.isAbsolute(relative))) throw new Error('Build, work and previous directories must not overlap');
    }
  }
  if (out === work || out === previous || work === previous) throw new Error('Build directories must differ');
  const requested = new Date(options.now ?? Date.now());
  if (!Number.isFinite(requested.getTime())) throw new Error('Invalid build time');
  const { windowStart, windowEnd } = networkWindow({}, requested);
  await rm(out, { recursive: true, force: true });
  await rm(work, { recursive: true, force: true });
  await mkdir(out, { recursive: true }); await mkdir(work, { recursive: true });
  const networks = [], failures = [], precedingReleases = [];
  for (const network of registry.networks) {
    const entry = { id: network.id, name: network.name, country: network.country, documentation: network.documentation };
    if (network.manifest) {
      networks.push({ ...entry, status: 'external', manifest: network.manifest });
      continue;
    }
    const { windowStart, windowEnd } = networkWindow(network, requested);
    Object.assign(entry, { license: network.license, rights: network.rights, windowStart: windowStart.toISOString(), windowEnd: windowEnd.toISOString() });
    const directory = path.join(out, network.id);
    const prefix = `${baseUrl.pathname.replace(/\/$/, '')}/${network.id}`;
    const previousDirectory = previous && path.join(previous, network.id);
    let retained = null;
    if (previousDirectory) {
      try { retained = await previousRelease(previousDirectory, prefix, requested); }
      catch (error) { console.warn(`${network.id}: previous release rejected: ${error.message}`); }
    }
    console.log(`${network.id}: building ${windowStart.toISOString()} .. ${windowEnd.toISOString()}`);
    try {
      const result = await buildNetwork(network, { ...options, identityBase: registry.identityBase, connectionIdentityBase: registry.connectionIdentityBase ?? `${registry.identityBase}/c`, baseUrl, out, work, windowStart, windowEnd });
      if (retained && retained.report.manifest.releaseId !== result.manifest.releaseId) {
        await copyPrevious(previousDirectory, directory, retained.report.manifest);
        precedingReleases.push({ directory: path.join(directory, 'releases', retained.report.manifest.releaseId), generatedAt: retained.build.generatedAt });
      }
      networks.push({ ...entry, status: 'ready', manifest: `${network.id}/manifest.jsonld`,
        stations: result.stations, releaseId: result.manifest.releaseId, coverageStart: result.manifest.coverageStart,
        coverageEnd: result.manifest.coverageEnd, generatedAt: result.build.generatedAt, excludedTrips: result.build.excludedTrips.length, counts: result.build.counts });
      console.log(`${network.id}: ${result.build.counts.connections} connections, ${result.build.counts.pages} pages`);
    } catch (error) {
      const message = error.message.slice(0, 5000);
      console.error(`${network.id}: ${message}`);
      failures.push({ network: network.id, error: message });
      await rm(directory, { recursive: true, force: true });
      if (retained) {
        await copyPrevious(previousDirectory, directory, retained.report.manifest);
        await writeJson(path.join(directory, 'manifest.jsonld'), retained.report.manifest);
        networks.push({ ...entry, license: retained.build.source.license, rights: retained.build.source.rights,
          status: 'retained', manifest: `${network.id}/manifest.jsonld`,
          stations: retained.stations, releaseId: retained.report.manifest.releaseId, generatedAt: retained.build.generatedAt,
          coverageStart: retained.report.manifest.coverageStart, coverageEnd: retained.report.manifest.coverageEnd, excludedTrips: retained.build.excludedTrips?.length ?? 0, counts: retained.build.counts,
          error: message });
      } else networks.push({ ...entry, status: 'unavailable', error: message });
    }
  }
  if (!networks.some(network => ['ready', 'retained'].includes(network.status))) throw new Error('No usable generated datasets; leaving the existing deployment untouched');
  const catalog = { generatedAt: new Date().toISOString(), windowStart: windowStart.toISOString(), windowEnd: windowEnd.toISOString(),
    converter: { name: 'gtfs2lc', version: converter.version }, networks };
  await writeJson(path.join(out, 'networks.json'), catalog);
  await writeJson(path.join(out, 'sources.json'), { sources: networks.filter(network => network.manifest).map(({ id, name, manifest }) => ({ id, name, manifest })) });
  await writeJson(path.join(out, 'failures.json'), failures);
  await writeFile(path.join(out, '.nojekyll'), '');
  const budget = options.maxBytes ?? 900_000_000;
  let bytes = await sizeOf(out);
  // Prefer current coverage over optional preceding releases when space is tight.
  for (const release of precedingReleases.sort((a, b) => a.generatedAt.localeCompare(b.generatedAt))) {
    if (bytes <= budget) break;
    await rm(release.directory, { recursive: true, force: true });
    bytes = await sizeOf(out);
  }
  if (bytes > budget) throw new Error(`Pages site exceeds size budget: ${bytes} bytes`);
  const summary = ['## Multimodal datasets', '', `gtfs2lc ${converter.version}; default local-transit window ${windowStart.toISOString()} → ${windowEnd.toISOString()}.`, '',
    '| Network | State | Connections | Excluded trips | Coverage end |', '| --- | --- | ---: | ---: | --- |',
    ...networks.map(network => `| ${network.name} | ${network.status} | ${network.counts?.connections ?? '—'} | ${network.excludedTrips ?? '—'} | ${network.coverageEnd ?? (network.status === 'external' ? 'External manifest' : '—')} |`),
    '', `Published size: ${(bytes / 1024 ** 2).toFixed(1)} MiB.`,
    ...(failures.length ? ['', 'Feed failures are recorded in `failures.json`; retained releases keep their original coverage and generation time.'] : [])].join('\n') + '\n';
  await writeFile(path.join(work, 'summary.md'), summary);
  if (process.env.GITHUB_STEP_SUMMARY) await appendFile(process.env.GITHUB_STEP_SUMMARY, summary);
  return { ...catalog, bytes, failures };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const { values } = parseArgs({ options: Object.fromEntries(['base-url', 'out', 'work', 'previous', 'archives', 'realtime-dir', 'registry', 'now'].map(name => [name, { type: 'string' }])) });
  try {
    const result = await buildSite({ baseUrl: values['base-url'], out: values.out, work: values.work, previous: values.previous,
      archives: values.archives && path.resolve(values.archives), realtimeDir: values['realtime-dir'] && path.resolve(values['realtime-dir']),
      registry: values.registry ? await readJson(values.registry) : undefined, now: values.now });
    console.log(`Prepared ${(result.bytes / 1024 ** 2).toFixed(1)} MiB for Pages (${result.failures.length} failed feed(s)).`);
    if (process.env.GITHUB_ACTIONS === 'true') {
      for (const failure of result.failures) console.log(`::warning::${failure.network}: build failed; see dataset build logs and failures.json`);
    }
  } catch (error) { console.error(error.stack ?? error); process.exitCode = 1; }
}
