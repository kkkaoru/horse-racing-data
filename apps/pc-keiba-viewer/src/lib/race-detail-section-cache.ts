// Run with bun.
import { isArcPredictionRace } from "./arc-prediction";
import type { RaceSource } from "./codes";
import { isOverseasKeibajoCode } from "./runner-format";

export const DETAIL_SECTION_CACHE_WARM_PARAM = "__cacheWarm";
export const PREDICTION_REFRESH_PARAM = "__predictionRefresh";

// Bumped v2->v3 on 2026-07-18 for cherry-picked commit a8f5ad1d (training
// section: emit a placeholder row per entrant with no jvd_hc/wc match). Same
// stale-cache trap as query-cache.ts / finish-prediction-inputs-cache.server.ts:
// any race whose "training" (or any other section sharing this version)
// payload had already been cached before this deploy would otherwise keep
// serving the pre-fix shape for up to DETAIL_SECTION_CACHE_AFTER_START_SECONDS
// (6 hours) past post time, and the per-race cache-bust endpoint would need
// to be called race-by-race to work around it. Bumping here invalidates every
// section's cache at once instead. Bumped v3->v4 on 2026-08-22 because the
// training section now reads the official+netkeiba union from R2 Catalog;
// cached pre-Catalog payloads must not survive the deployment.
export const DETAIL_SECTION_CACHE_VERSION = "v4";
// Bumped v4->v5 on 2026-08-23 because training now unions netkeiba backup
// workouts (including intermediate type=1 pages). Cached official-only
// placeholder payloads must not survive. Bumped v5->v6 on 2026-09-05 to
// invalidate empty edge-cache responses written before Catalog-first training
// backfill completed; read-time validation now prevents the same stale state.
const TRAINING_DETAIL_SECTION_CACHE_VERSION = "v6";
// Bumped v10->v11 on 2026-08-23 because Catalog condition history now filters
// by cell-matching class, age, condition-key, race-title, and ungraded-OP
// empty-grade. Cached mixed-class payloads must not survive.
// Bumped v11->v12 on 2026-08-23 because includeGrade now matches empty grades
// for 2歳未勝利/新馬. Cached empty 枠 payloads must not survive.
// Bumped v12->v13 on 2026-08-23 because includeGrade now applies only to
// listed-or-higher codes. Cached 特別 (E) zero-history payloads must not survive.
// Bumped v13->v14 on 2026-08-23 because Catalog finish-position stats now
// include horse-level details. Cached empty-details payloads must not survive.
// Bumped v14->v15 because the viewer parser now keeps those details instead of
// dropping them. Cached empty-details v14 payloads must not survive.
// Bumped v15->v16 because condition clocks now use exact kyori inside the
// cell-router distance band. Cached mixed-distance 最速 (e.g. 1000m 57.5 on a
// 1700m card) must not survive.
// Bumped v16->v17 because JRA listed/OP/G3+ condition history now matches
// venue and race name only. Cached mixed-class listed payloads must not survive.
// Bumped v17->v18 to exclude zero-sentinel market values from statistics.
// Older numerical scores are incompatible, including the former v16 fallback.
// v19 invalidates the old Arc same-venue cohort, including shared heatmap condition fragments.
const CONDITION_DETAIL_SECTION_CACHE_VERSION: string = "v19";
// Bumped v7->v9 on 2026-08-23 because similar/bloodline/time-score now prefer
// R2 Catalog rows with empty details. Cached Neon jsonb payloads must not
// survive. v8 remains the overseas history version.
// Bumped v9->v10 because incomplete Catalog bloodline coverage now runs the
// bounded Neon relaxation fallback for every section that consumes it.
const DOMESTIC_RATE_STATS_DETAIL_SECTION_CACHE_VERSION = "v10";
const OVERSEAS_HISTORY_DETAIL_SECTION_CACHE_VERSION = "v8";
// Invalidate only time-score payloads after domestic history routing and
// numeric decoding fixes; query-cache versions cannot refresh section caches.
const TIME_SCORE_DETAIL_SECTION_CACHE_VERSION: string = "v11";
// Independent generation for neutral missing bloodline counts and corrected
// profile name matching; invalidates domestic v10 and overseas v8 scores only.
const OVERALL_SCORE_DETAIL_SECTION_CACHE_VERSION: string = "v11";
const PREMIUM_DATA_TOP_DETAIL_SECTION_CACHE_VERSION = "v2";

export const DETAIL_SECTION_CACHE_AFTER_START_SECONDS = 6 * 60 * 60;

export const DETAIL_SECTION_CACHEABLE_SECTIONS = [
  "ability",
  "bloodline",
  "condition",
  "premium-data-top",
  "overall-score",
  "pace-prediction",
  "results",
  "similar",
  "time-score",
  "training",
] as const;

export const DETAIL_SECTION_QUEUE_HEATMAP_SECTION = "win-rate-heatmap";

// Win-rate heatmap is warmed by HeatmapWarmWorkflow, not by this queue: in the
// shared queue heatmap messages were dropped after max_retries under backlog.
export const DEFAULT_RACE_DETAIL_CACHE_WARM_SECTIONS = [
  "time-score",
  "results",
  "training",
  "condition",
  "similar",
  "bloodline",
  "overall-score",
] as const;

export type DetailSectionCacheableSection = (typeof DETAIL_SECTION_CACHEABLE_SECTIONS)[number];

export type DetailSectionQueueWarmSection =
  | DetailSectionCacheableSection
  | typeof DETAIL_SECTION_QUEUE_HEATMAP_SECTION;

const usesOverseasHistory = (section: DetailSectionCacheableSection): boolean =>
  section === "bloodline" || section === "results" || section === "similar";

const getDetailSectionCacheVersion = (
  section: DetailSectionCacheableSection,
  keibajoCode: string,
): string => {
  if (isOverseasKeibajoCode(keibajoCode) && (section === "time-score" || section === "similar"))
    return "v12-overseas-readers";
  if (section === "time-score") {
    return TIME_SCORE_DETAIL_SECTION_CACHE_VERSION;
  }
  if (section === "overall-score") {
    return OVERALL_SCORE_DETAIL_SECTION_CACHE_VERSION;
  }
  if (section === "premium-data-top") {
    return PREMIUM_DATA_TOP_DETAIL_SECTION_CACHE_VERSION;
  }
  if (section === "condition") {
    return CONDITION_DETAIL_SECTION_CACHE_VERSION;
  }
  if (section === "training") {
    return TRAINING_DETAIL_SECTION_CACHE_VERSION;
  }
  if ((section === "bloodline" || section === "similar") && !isOverseasKeibajoCode(keibajoCode)) {
    return DOMESTIC_RATE_STATS_DETAIL_SECTION_CACHE_VERSION;
  }
  if (isOverseasKeibajoCode(keibajoCode) && usesOverseasHistory(section)) {
    return OVERSEAS_HISTORY_DETAIL_SECTION_CACHE_VERSION;
  }
  return DETAIL_SECTION_CACHE_VERSION;
};

export interface DetailSectionCacheWarmMessage {
  day: string;
  keibajoCode: string;
  month: string;
  raceNumber: string;
  section: DetailSectionQueueWarmSection;
  source: RaceSource;
  year: string;
}

export interface RaceDetailSsrCacheWarmMessage {
  day: string;
  keibajoCode: string;
  kind: "race-detail-ssr";
  month: string;
  raceNumber: string;
  source: RaceSource;
  year: string;
}

export const isDetailSectionCacheableSection = (
  value: string,
): value is DetailSectionCacheableSection =>
  DETAIL_SECTION_CACHEABLE_SECTIONS.some((section) => section === value);

export interface DetailSectionCacheKeyInput {
  day: string;
  keibajoCode: string;
  month: string;
  raceNumber: string;
  section: DetailSectionCacheableSection;
  year: string;
}

const DETAIL_SECTION_CACHE_KEY_PREFIX = "race-detail-section";
const DETAIL_SECTION_CACHE_KEY_QUERY = "default";
const CACHE_GENERATION_SEGMENT = ":g";
// Generation of a race that has never been busted (its generation key is absent).
export const INITIAL_CACHE_GENERATION = "0";
const INITIAL_GENERATION_SUFFIX = `${CACHE_GENERATION_SEGMENT}${INITIAL_CACHE_GENERATION}`;
const GENERATIONAL_KEY_PATTERN = /:g\d+$/u;

const joinDetailSectionCacheKey = (input: DetailSectionCacheKeyInput, version: string): string =>
  [
    DETAIL_SECTION_CACHE_KEY_PREFIX,
    version,
    input.year,
    input.month,
    input.day,
    input.keibajoCode,
    input.raceNumber,
    input.section,
    DETAIL_SECTION_CACHE_KEY_QUERY,
  ].join(":");

export const buildDetailSectionCacheKey = (input: DetailSectionCacheKeyInput): string =>
  joinDetailSectionCacheKey(
    input,
    input.section === "results" && isArcPredictionRace({ ...input, source: "jra" })
      ? "v9-arc-complete-results"
      : getDetailSectionCacheVersion(input.section, input.keibajoCode),
  );

// The race's cache generation is the last key segment, so a bust rotates every
// key (KV and the Cache API URL derived from it) with one generation put.
export const withCacheGeneration = (baseKey: string, generation: string): string =>
  `${baseKey}${CACHE_GENERATION_SEGMENT}${generation}`;

// shortcut: keys written before generations existed stay readable only while a
// race has never been busted (generation "0"); drop this once they expire (30 d).
export const getLegacyCacheKey = (cacheKey: string): string | null =>
  cacheKey.endsWith(INITIAL_GENERATION_SUFFIX)
    ? cacheKey.slice(0, -INITIAL_GENERATION_SUFFIX.length)
    : null;

export const isGenerationalCacheKey = (cacheKey: string): boolean =>
  GENERATIONAL_KEY_PATTERN.test(cacheKey);

// v2 invalidates Cache API entries created before race cache busts could
// reliably replace pre-race training data: keys now end with the race
// generation, so a bust also rotates this Cache API URL.
const CACHE_API_URL_BASE = "https://pc-keiba-viewer.local/detail-section-cache/v2/";

export const buildDetailSectionCacheRequest = (cacheKey: string): Request =>
  new Request(`${CACHE_API_URL_BASE}${encodeURIComponent(cacheKey)}`);

export const buildDetailSectionApiPath = ({
  day,
  keibajoCode,
  month,
  raceNumber,
  section,
  year,
}: Omit<DetailSectionCacheWarmMessage, "source">): string =>
  `/api/races/${year}/${month}/${day}/${keibajoCode}/${raceNumber}/sections/${section}`;

export const stripDetailSectionCacheWarmParams = (
  searchParams: URLSearchParams,
): URLSearchParams => {
  const next = new URLSearchParams(searchParams);
  next.delete(DETAIL_SECTION_CACHE_WARM_PARAM);
  next.delete(PREDICTION_REFRESH_PARAM);
  return next;
};

export const isDefaultDetailSectionCacheRequest = (
  section: string,
  searchParams: URLSearchParams,
): section is DetailSectionCacheableSection =>
  isDetailSectionCacheableSection(section) &&
  stripDetailSectionCacheWarmParams(searchParams).toString() === "";

export const getJstDateParts = (date: Date): { day: string; month: string; year: string } => {
  const formatter = new Intl.DateTimeFormat("en-CA", {
    day: "2-digit",
    month: "2-digit",
    timeZone: "Asia/Tokyo",
    year: "numeric",
  });
  const parts = Object.fromEntries(
    formatter.formatToParts(date).map((part) => [part.type, part.value]),
  );
  return {
    day: parts.day ?? "01",
    month: parts.month ?? "01",
    year: parts.year ?? "1970",
  };
};

export const getTomorrowJstDateParts = (
  baseDate = new Date(),
): { day: string; month: string; year: string } => {
  const tomorrow = new Date(baseDate.getTime() + 24 * 60 * 60 * 1000);
  return getJstDateParts(tomorrow);
};

export const parseIsoDateParts = (
  value: string | null,
): { day: string; month: string; year: string } | null => {
  const match = value?.match(/^(\d{4})-(\d{2})-(\d{2})$/u);
  if (!match) {
    return null;
  }
  const [, year, month, day] = match;
  return year && month && day ? { day, month, year } : null;
};
