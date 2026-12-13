// Run with bun. Hyperdrive-direct read of today's (and upcoming days') races
// for the hot worker's self-discovery path. Lists `jvd_ra` (JRA) and `nvd_ra`
// (NAR) for the JST date(s) and upserts each row into `odds_fetch_state` so
// the per-minute polling cron has something to plan against, even when the
// legacy worker is down and `forwardRaceSourceToHot` never fires.
//
// This is purely SELECT against Hyperdrive; no INSERT/UPDATE/DELETE flows
// into Postgres. The hot D1 upsert uses `on conflict(race_key) do update`
// so the legacy worker's later forwarded payload still wins when it lands.
//
// NAR per-race deba URLs are resolved by fetching each venue's RaceList HTML
// once (one request per venue) and joining the per-race DebaTable links onto
// the Hyperdrive rows. Without this, the scraper would fall back to the venue
// race-list page, which exposes no odds links, and every fetch-odds job would
// throw "odds rows are empty". JRA URLs are now built via the netkeiba-style
// checksum builder shared with the viewer (`buildJraEntryUrlFromRace`), so
// JRA races also get a proper per-race entry URL instead of a placeholder.

import { LOCAL_KEIBAJO_TO_NAR_BABA_CODE } from "horse-racing-realtime/nar";
import type { Pool } from "pg";

import { formatError } from "./format-error";
import { invalidateRaceListInKv } from "./gates/race-list-kv-cache";
import { buildJraEntryUrlFromRace } from "./jra";
import {
  createJraOverseasRaceResolver,
  resolveKnownOverseasEntryUrl,
  type JraOverseasRaceResolver,
  type JraOverseasRaceResolution,
} from "./jra-overseas";
import { fetchRaceLinksFromRaceList, fetchTodayRaceListUrls } from "./keiba-go";
import { readCatalogRaceDayListRows } from "./catalog-race-day-list";
import { logFetch, upsertOddsFetchState } from "./storage";
import { formatRaceStartJst, getTodayJst } from "./time";
import type { Env, OddsSource } from "./types";

const NAR_BABA_CODE_LOOKUP: Record<string, string> = LOCAL_KEIBAJO_TO_NAR_BABA_CODE;

export interface TodayRaceRow {
  source: OddsSource;
  kaisaiNen: string;
  kaisaiTsukihi: string;
  keibajoCode: string;
  raceBango: string;
  raceKey: string;
  raceStartAtJst: string;
  debaUrl: string;
  oddsLinksJson: string;
}

export interface ListTodayRacesContext {
  pool?: Pool;
  resolveJraOverseasRace?: JraOverseasRaceResolver;
  resolveNarDebaUrl?: NarDebaUrlResolver;
}

export interface PopulateTodayContext {
  pool?: Pool;
  resolveJraOverseasRace?: JraOverseasRaceResolver;
  resolveNarDebaUrl?: NarDebaUrlResolver;
}

export type NarDebaUrlResolver = (input: NarDebaUrlResolverInput) => Promise<string | null>;

export interface NarDebaUrlResolverInput {
  yyyymmdd: string;
  keibajoCode: string;
  raceBango: string;
}

interface SourcedRaceRow {
  [key: string]: unknown;
  source: OddsSource;
  kaisai_nen: string;
  kaisai_tsukihi: string;
  keibajo_code: string;
  race_bango: string;
  hasso_jikoku: string | null;
  kaisai_kai: string | null;
  kaisai_nichime: string | null;
  kyosomei_hondai?: string | null;
}

interface IntermediateRow {
  source: OddsSource;
  kaisaiNen: string;
  kaisaiTsukihi: string;
  keibajoCode: string;
  raceBango: string;
  raceKey: string;
  raceStartAtJst: string | null;
  jvRaceStartAtJst: string | null;
  kaisaiKai: string | null;
  kaisaiNichime: string | null;
  kyosomeiHondai: string | null;
}

interface ResolvedRaceDetails {
  debaUrl: string;
  raceStartAtJst: string;
}

interface AttachDebaUrlInput {
  resolveJraOverseasRace: JraOverseasRaceResolver;
  resolveNarDebaUrl: NarDebaUrlResolver;
  row: IntermediateRow;
}

interface NarVenue {
  yyyymmdd: string;
  keibajoCode: string;
  babaCode: string;
}

interface LogPopulateNarVenueInput {
  db: D1Database;
  venue: NarVenue;
  status: string;
  message: string;
  jobType?: string;
}

interface PrepareNarResolverInput {
  db: D1Database;
  rows: IntermediateRow[];
  override: NarDebaUrlResolver | undefined;
}

interface InvalidationTarget {
  source: OddsSource;
  yyyymmdd: string;
}

interface NarDebaUrlSynthInput {
  yyyymmdd: string;
  babaCode: string;
  raceBango: string;
}

interface FetchNarVenueLinksWithOfficialUrlsInput {
  db: D1Database;
  officialUrls: Map<string, string>;
  venue: NarVenue;
}

const KEIBAJO_CODE_PAD_WIDTH = 2;
const RACE_BANGO_PAD_WIDTH = 2;
const KAISAI_KAI_PAD_WIDTH = 2;
const KAISAI_NICHIME_PAD_WIDTH = 2;
const HHMM_PATTERN = /^\d{4}$/u;
const NUMERIC_KEIBAJO_CODE_PATTERN = /^\d+$/u;
const EMPTY_ODDS_LINKS_JSON = "{}";
const MS_PER_DAY = 24 * 60 * 60 * 1000;
const DEFAULT_DAYS_AHEAD = 2;
const POPULATE_NAR_VENUE_JOB_TYPE = "populate-nar-venue";
const POPULATE_NAR_VENUE_HYPERDRIVE_FALLBACK_JOB_TYPE = "populate-nar-venue-hyperdrive-fallback";
const POPULATE_EMPTY_STATUS = "empty";
const POPULATE_ERROR_STATUS = "error";
const POPULATE_FALLBACK_STATUS = "fallback";
const KEIBA_GO_DEBA_TABLE_BASE_URL = "https://www.keiba.go.jp/KeibaWeb/TodayRaceInfo/DebaTable";

const SELECT_TODAY_RACES_SQL = `
  select 'jra' as source, kaisai_nen, kaisai_tsukihi, keibajo_code, race_bango, hasso_jikoku, kaisai_kai, kaisai_nichime, kyosomei_hondai
  from jvd_ra
  where kaisai_nen = $1 and kaisai_tsukihi = $2
  union all
  select 'nar' as source, kaisai_nen, kaisai_tsukihi, keibajo_code, race_bango, hasso_jikoku, null as kaisai_kai, null as kaisai_nichime, null as kyosomei_hondai
  from nvd_ra
  where kaisai_nen = $1 and kaisai_tsukihi = $2
  order by source, keibajo_code, race_bango
`;

const isOddsSource = (value: unknown): value is OddsSource => value === "jra" || value === "nar";

const isNonEmptyString = (value: unknown): value is string =>
  typeof value === "string" && value.length > 0;

const isNullableString = (value: unknown): value is string | null =>
  value === null || typeof value === "string";

const isCompleteRow = (row: Record<string, unknown>): row is SourcedRaceRow =>
  isOddsSource(row.source) &&
  isNonEmptyString(row.kaisai_nen) &&
  isNonEmptyString(row.kaisai_tsukihi) &&
  isNonEmptyString(row.keibajo_code) &&
  isNonEmptyString(row.race_bango) &&
  isNullableString(row.hasso_jikoku) &&
  isNullableString(row.kaisai_kai) &&
  isNullableString(row.kaisai_nichime);

const normaliseCode = (value: string, width: number): string => value.padStart(width, "0");

const buildRaceKey = (row: SourcedRaceRow): string => {
  const keibajoCode = normaliseCode(row.keibajo_code, KEIBAJO_CODE_PAD_WIDTH);
  const raceBango = normaliseCode(row.race_bango, RACE_BANGO_PAD_WIDTH);
  return `${row.source}:${row.kaisai_nen}:${row.kaisai_tsukihi}:${keibajoCode}:${raceBango}`;
};

const isOverseasJraRow = (row: SourcedRaceRow): boolean =>
  row.source === "jra" && !NUMERIC_KEIBAJO_CODE_PATTERN.test(row.keibajo_code);

const buildRaceStartAtJst = (row: SourcedRaceRow): string | null => {
  const hhmm = row.hasso_jikoku;
  if (!hhmm || !HHMM_PATTERN.test(hhmm)) {
    return null;
  }
  return formatRaceStartJst(row.kaisai_nen, row.kaisai_tsukihi, hhmm);
};

const toIntermediateRow = (row: SourcedRaceRow): IntermediateRow | null => {
  const overseasJra = isOverseasJraRow(row);
  const kyosomeiHondai = row.kyosomei_hondai?.trim() || null;
  if (overseasJra && !kyosomeiHondai) {
    return null;
  }
  const jvRaceStartAtJst = buildRaceStartAtJst(row);
  if (!overseasJra && !jvRaceStartAtJst) {
    return null;
  }
  return {
    jvRaceStartAtJst,
    kaisaiKai: row.kaisai_kai,
    kaisaiNen: row.kaisai_nen,
    kaisaiNichime: row.kaisai_nichime,
    kaisaiTsukihi: row.kaisai_tsukihi,
    keibajoCode: normaliseCode(row.keibajo_code, KEIBAJO_CODE_PAD_WIDTH),
    kyosomeiHondai,
    raceBango: normaliseCode(row.race_bango, RACE_BANGO_PAD_WIDTH),
    raceKey: buildRaceKey(row),
    raceStartAtJst: overseasJra ? null : jvRaceStartAtJst,
    source: row.source,
  };
};

const splitYyyymmdd = (yyyymmdd: string): { kaisaiNen: string; kaisaiTsukihi: string } => ({
  kaisaiNen: yyyymmdd.slice(0, 4),
  kaisaiTsukihi: yyyymmdd.slice(4, 8),
});

const buildVenueKey = (yyyymmdd: string, keibajoCode: string): string =>
  `${yyyymmdd}:${keibajoCode}`;

const collectNarVenues = (rows: IntermediateRow[]): NarVenue[] => {
  const seen = new Map<string, NarVenue>();
  rows.forEach((row) => {
    if (row.source !== "nar") {
      return;
    }
    const babaCode = NAR_BABA_CODE_LOOKUP[row.keibajoCode];
    if (!babaCode) {
      console.warn(
        `[scheduled-race-list] skipping NAR venue with unknown keibajoCode=${row.keibajoCode}`,
      );
      return;
    }
    const yyyymmdd = `${row.kaisaiNen}${row.kaisaiTsukihi}`;
    seen.set(buildVenueKey(yyyymmdd, row.keibajoCode), {
      babaCode,
      keibajoCode: row.keibajoCode,
      yyyymmdd,
    });
  });
  return Array.from(seen.values());
};

const logPopulateNarVenue = async (input: LogPopulateNarVenueInput): Promise<void> => {
  const raceKey = `nar:${input.venue.yyyymmdd}:${input.venue.keibajoCode}`;
  const message = `babaCode=${input.venue.babaCode} ${input.message}`;
  const jobType = input.jobType ?? POPULATE_NAR_VENUE_JOB_TYPE;
  await logFetch(input.db, jobType, input.status, raceKey, message).catch((error) => {
    console.warn(`[scheduled-race-list] logPopulateNarVenue failed`, error);
  });
};

const fetchNarVenueLinksWithOfficialUrls = async (
  input: FetchNarVenueLinksWithOfficialUrlsInput,
): Promise<Map<string, string>> => {
  const venueUrl = input.officialUrls.get(input.venue.babaCode);
  if (!venueUrl) {
    await logPopulateNarVenue({
      db: input.db,
      message: "RaceList URL is not listed on TodayRaceInfoTop",
      status: POPULATE_EMPTY_STATUS,
      venue: input.venue,
    });
    return new Map();
  }
  try {
    const links = await fetchRaceLinksFromRaceList(venueUrl);
    if (links.length === 0) {
      await logPopulateNarVenue({
        db: input.db,
        message: `0 race links from ${venueUrl}`,
        status: POPULATE_EMPTY_STATUS,
        venue: input.venue,
      });
    }
    return new Map(
      links.map((link) => [link.raceNumber.padStart(RACE_BANGO_PAD_WIDTH, "0"), link.url]),
    );
  } catch (error) {
    await logPopulateNarVenue({
      db: input.db,
      message: `failed to fetch ${venueUrl}: ${formatError(error)}`,
      status: POPULATE_ERROR_STATUS,
      venue: input.venue,
    });
    return new Map();
  }
};

const fetchOfficialRaceListUrlMap = async (
  db: D1Database,
  yyyymmdd: string,
): Promise<Map<string, string>> => {
  try {
    const urls = await fetchTodayRaceListUrls(yyyymmdd);
    return new Map(urls.map((item) => [item.babaCode, item.url]));
  } catch (error) {
    await logFetch(
      db,
      POPULATE_NAR_VENUE_JOB_TYPE,
      POPULATE_ERROR_STATUS,
      `nar:${yyyymmdd}`,
      `failed to fetch TodayRaceInfoTop: ${formatError(error)}`,
    ).catch((logError) => {
      console.warn(`[scheduled-race-list] top page log failed`, logError);
    });
    return new Map();
  }
};

// Hyperdrive fallback (task F2 A): when CloudFront blocks the Worker from
// fetching `keiba.go` RaceList HTML (404 / connection error) the venue map
// comes back empty. In that case synthesize the per-race DebaTable URL from
// the data we already have — Hyperdrive's `nvd_ra` row supplies `babaCode`
// + `yyyymmdd` + `raceBango`, and the keiba.go URL pattern is purely
// deterministic. Without this fallback, every NAR race is permanently
// skipped whenever the keiba.go origin is unreachable from the Worker IP.
const buildNarDebaUrlFromHyperdrive = (input: NarDebaUrlSynthInput): string => {
  const raceDate = `${input.yyyymmdd.slice(0, 4)}%2F${input.yyyymmdd.slice(4, 6)}%2F${input.yyyymmdd.slice(6, 8)}`;
  return `${KEIBA_GO_DEBA_TABLE_BASE_URL}?k_raceDate=${raceDate}&k_raceNo=${Number(
    input.raceBango,
  )}&k_babaCode=${input.babaCode}`;
};

const buildHyperdriveNarResolver = (
  db: D1Database,
  narRows: IntermediateRow[],
): NarDebaUrlResolver => {
  const byKey = new Map<string, string>();
  narRows.forEach((row) => {
    const babaCode = NAR_BABA_CODE_LOOKUP[row.keibajoCode];
    if (!babaCode) {
      return;
    }
    const yyyymmdd = `${row.kaisaiNen}${row.kaisaiTsukihi}`;
    byKey.set(`${buildVenueKey(yyyymmdd, row.keibajoCode)}:${row.raceBango}`, babaCode);
  });
  return async ({ yyyymmdd, keibajoCode, raceBango }) => {
    const babaCode = byKey.get(`${buildVenueKey(yyyymmdd, keibajoCode)}:${raceBango}`);
    if (!babaCode) {
      return null;
    }
    const synthesized = buildNarDebaUrlFromHyperdrive({ babaCode, raceBango, yyyymmdd });
    await logPopulateNarVenue({
      db,
      jobType: POPULATE_NAR_VENUE_HYPERDRIVE_FALLBACK_JOB_TYPE,
      message: `synthesized deba URL ${synthesized} (raceBango=${raceBango})`,
      status: POPULATE_FALLBACK_STATUS,
      venue: { babaCode, keibajoCode, yyyymmdd },
    });
    return synthesized;
  };
};

const buildDefaultNarResolver =
  (venueLinkMap: Map<string, Map<string, string>>): NarDebaUrlResolver =>
  async ({ yyyymmdd, keibajoCode, raceBango }) =>
    venueLinkMap.get(buildVenueKey(yyyymmdd, keibajoCode))?.get(raceBango) ?? null;

const prepareNarResolver = async (input: PrepareNarResolverInput): Promise<NarDebaUrlResolver> => {
  if (input.override) {
    return input.override;
  }
  const venues = collectNarVenues(input.rows);
  const officialUrlsByDate = new Map<string, Map<string, string>>();
  for (const venue of venues) {
    if (!officialUrlsByDate.has(venue.yyyymmdd)) {
      officialUrlsByDate.set(
        venue.yyyymmdd,
        await fetchOfficialRaceListUrlMap(input.db, venue.yyyymmdd),
      );
    }
  }
  const entries = await Promise.all(
    venues.map(async (venue): Promise<[string, Map<string, string>]> => {
      const links = await fetchNarVenueLinksWithOfficialUrls({
        db: input.db,
        officialUrls: officialUrlsByDate.get(venue.yyyymmdd)!,
        venue,
      });
      return [buildVenueKey(venue.yyyymmdd, venue.keibajoCode), links];
    }),
  );
  // Primary resolver = keiba.go RaceList HTML links.
  // Fallback resolver = synthesized DebaTable URL from Hyperdrive data,
  // used when CloudFront 404s the Worker's RaceList fetch (task F2 A).
  const primary = buildDefaultNarResolver(new Map(entries));
  const fallback = buildHyperdriveNarResolver(input.db, input.rows);
  return async (resolverInput) => (await primary(resolverInput)) ?? (await fallback(resolverInput));
};

const padJraSegment = (value: string | null, width: number): string | null =>
  value ? value.padStart(width, "0") : null;

const resolveDomesticJraDetails = (row: IntermediateRow): ResolvedRaceDetails | null => {
  const debaUrl = buildJraEntryUrlFromRace({
    hasso_jikoku: null,
    kaisai_kai: padJraSegment(row.kaisaiKai, KAISAI_KAI_PAD_WIDTH),
    kaisai_nen: row.kaisaiNen,
    kaisai_nichime: padJraSegment(row.kaisaiNichime, KAISAI_NICHIME_PAD_WIDTH),
    kaisai_tsukihi: row.kaisaiTsukihi,
    keibajo_code: row.keibajoCode,
    kyosomei_hondai: null,
    race_bango: row.raceBango,
  });
  if (!debaUrl) {
    console.warn(
      `[scheduled-race-list] JRA per-race entry URL build failed, skipping raceKey=${row.raceKey}`,
    );
    return null;
  }
  return { debaUrl, raceStartAtJst: row.raceStartAtJst! };
};

const resolveKnownOverseasFallback = (row: IntermediateRow): JraOverseasRaceResolution | null => {
  const debaUrl = resolveKnownOverseasEntryUrl(row.raceKey);
  if (!debaUrl || !row.jvRaceStartAtJst) {
    return null;
  }
  return { debaUrl, raceStartAtJst: row.jvRaceStartAtJst };
};

const resolveOverseasJraDetails = async (
  row: IntermediateRow,
  resolver: JraOverseasRaceResolver,
): Promise<JraOverseasRaceResolution | null> => {
  try {
    const resolution = await resolver({
      kaisaiNen: row.kaisaiNen,
      kaisaiTsukihi: row.kaisaiTsukihi,
      kyosomeiHondai: row.kyosomeiHondai!,
    });
    if (resolution) {
      return resolution;
    }
  } catch (error) {
    console.warn(
      `[scheduled-race-list] JRA overseas race resolution failed, trying known entry URL raceKey=${row.raceKey}: ${formatError(error)}`,
    );
    return resolveKnownOverseasFallback(row);
  }
  const fallback = resolveKnownOverseasFallback(row);
  if (fallback) {
    console.warn(
      `[scheduled-race-list] JRA overseas official resolve missed, using known entry URL raceKey=${row.raceKey}`,
    );
    return fallback;
  }
  console.warn(
    `[scheduled-race-list] JRA overseas race URL or post time not found, skipping raceKey=${row.raceKey}`,
  );
  return null;
};

const resolveJraDetails = async (
  row: IntermediateRow,
  resolver: JraOverseasRaceResolver,
): Promise<ResolvedRaceDetails | null> =>
  NUMERIC_KEIBAJO_CODE_PATTERN.test(row.keibajoCode)
    ? resolveDomesticJraDetails(row)
    : resolveOverseasJraDetails(row, resolver);

const resolveRaceDetails = async (
  input: AttachDebaUrlInput,
): Promise<ResolvedRaceDetails | null> => {
  if (input.row.source === "jra") {
    return resolveJraDetails(input.row, input.resolveJraOverseasRace);
  }
  const yyyymmdd = `${input.row.kaisaiNen}${input.row.kaisaiTsukihi}`;
  const debaUrl = await input.resolveNarDebaUrl({
    keibajoCode: input.row.keibajoCode,
    raceBango: input.row.raceBango,
    yyyymmdd,
  });
  if (!debaUrl) {
    console.warn(
      `[scheduled-race-list] NAR per-race deba URL not found, skipping raceKey=${input.row.raceKey}`,
    );
    return null;
  }
  return { debaUrl, raceStartAtJst: input.row.raceStartAtJst! };
};

const attachDebaUrl = async (input: AttachDebaUrlInput): Promise<TodayRaceRow | null> => {
  const details = await resolveRaceDetails(input);
  if (!details) {
    return null;
  }
  return {
    debaUrl: details.debaUrl,
    kaisaiNen: input.row.kaisaiNen,
    kaisaiTsukihi: input.row.kaisaiTsukihi,
    keibajoCode: input.row.keibajoCode,
    oddsLinksJson: EMPTY_ODDS_LINKS_JSON,
    raceBango: input.row.raceBango,
    raceKey: input.row.raceKey,
    raceStartAtJst: details.raceStartAtJst,
    source: input.row.source,
  };
};

const readTodayRaceRows = async (
  env: Env,
  yyyymmdd: string,
  context: ListTodayRacesContext,
): Promise<Record<string, unknown>[]> => {
  if (context.pool === undefined) return readCatalogRaceDayListRows(env, yyyymmdd);
  const { kaisaiNen, kaisaiTsukihi } = splitYyyymmdd(yyyymmdd);
  const result = await context.pool.query<Record<string, unknown>>(SELECT_TODAY_RACES_SQL, [
    kaisaiNen,
    kaisaiTsukihi,
  ]);
  return result.rows;
};

export const listTodayRacesFromHyperdrive = async (
  env: Env,
  yyyymmdd: string,
  context: ListTodayRacesContext = {},
): Promise<TodayRaceRow[]> => {
  // Production reads the R2 Catalog; the pool is only an injected test seam so
  // populate never needs Hyperdrive→Neon to learn which races exist.
  const rows: Record<string, unknown>[] = await readTodayRaceRows(env, yyyymmdd, context);
  const intermediates = rows
    .filter(isCompleteRow)
    .map(toIntermediateRow)
    .filter((entry): entry is IntermediateRow => entry !== null);
  const resolveNarDebaUrl = await prepareNarResolver({
    db: env.REALTIME_HOT_DB,
    override: context.resolveNarDebaUrl,
    rows: intermediates,
  });
  const resolveJraOverseasRace = context.resolveJraOverseasRace ?? createJraOverseasRaceResolver();
  const resolved = await Promise.all(
    intermediates.map((row) => attachDebaUrl({ resolveJraOverseasRace, resolveNarDebaUrl, row })),
  );
  return resolved.filter((entry): entry is TodayRaceRow => entry !== null);
};

export interface PopulateTodayOddsFetchStateResult {
  inserted: number;
  total: number;
}

const collectInvalidationTargets = (rows: TodayRaceRow[]): InvalidationTarget[] => {
  const seen = new Map<string, InvalidationTarget>();
  rows.forEach((row) => {
    const yyyymmdd = `${row.kaisaiNen}${row.kaisaiTsukihi}`;
    seen.set(`${row.source}:${yyyymmdd}`, { source: row.source, yyyymmdd });
  });
  return Array.from(seen.values());
};

const populateOddsFetchStateForDate = async (
  env: Env,
  yyyymmdd: string,
  context: PopulateTodayContext,
): Promise<PopulateTodayOddsFetchStateResult> => {
  const rows = await listTodayRacesFromHyperdrive(env, yyyymmdd, {
    pool: context.pool,
    resolveJraOverseasRace: context.resolveJraOverseasRace,
    resolveNarDebaUrl: context.resolveNarDebaUrl,
  });
  const changed = await Promise.all(
    rows.map((row) =>
      upsertOddsFetchState(env.REALTIME_HOT_DB, {
        debaUrl: row.debaUrl,
        kaisaiNen: row.kaisaiNen,
        kaisaiTsukihi: row.kaisaiTsukihi,
        keibajoCode: row.keibajoCode,
        oddsLinksJson: row.oddsLinksJson,
        raceBango: row.raceBango,
        raceKey: row.raceKey,
        raceStartAtJst: row.raceStartAtJst,
        source: row.source,
      }),
    ),
  );
  await Promise.all(
    collectInvalidationTargets(rows.filter((_, index) => changed[index])).map((target) =>
      invalidateRaceListInKv(env, target.source, target.yyyymmdd),
    ),
  );
  return { inserted: rows.length, total: rows.length };
};

export const populateTodayOddsFetchState = async (
  env: Env,
  now: Date,
  context: PopulateTodayContext = {},
): Promise<PopulateTodayOddsFetchStateResult> =>
  populateOddsFetchStateForDate(env, getTodayJst(now), context);

export interface PerDayPopulateResult {
  yyyymmdd: string;
  inserted: number;
  total: number;
}

export interface PopulateMultiDayResult {
  inserted: number;
  total: number;
  perDay: PerDayPopulateResult[];
}

const collectTargetDates = (baseDate: Date, daysAhead: number): string[] => {
  const baseMs = baseDate.getTime();
  return Array.from({ length: daysAhead + 1 }, (_, offset) =>
    getTodayJst(new Date(baseMs + offset * MS_PER_DAY)),
  );
};

export const populateMultiDayOddsFetchState = async (
  env: Env,
  baseDate: Date,
  daysAhead: number = DEFAULT_DAYS_AHEAD,
  context: PopulateTodayContext = {},
): Promise<PopulateMultiDayResult> => {
  const targetDates = collectTargetDates(baseDate, daysAhead);
  const perDay = await Promise.all(
    targetDates.map(async (yyyymmdd): Promise<PerDayPopulateResult> => {
      const result = await populateOddsFetchStateForDate(env, yyyymmdd, context);
      return { inserted: result.inserted, total: result.total, yyyymmdd };
    }),
  );
  const inserted = perDay.reduce((acc, entry) => acc + entry.inserted, 0);
  const total = perDay.reduce((acc, entry) => acc + entry.total, 0);
  return { inserted, perDay, total };
};
