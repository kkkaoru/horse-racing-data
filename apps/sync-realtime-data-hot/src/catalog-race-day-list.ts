// Runs with bun. Cloudflare-side day list for the hot worker's self-discovery
// path: the R2 Catalog reads `jvd_ra`/`nvd_ra` itself, so populate no longer
// needs Hyperdrive→Neon to learn which races exist today.
import type { Env } from "./types";

const ENDPOINT: string = "https://pc-keiba-r2-catalog.internal/v1/race-day-list";
const TIMEOUT_MS: number = 35_000;
const MAX_RACES: number = 4096;
const DATE: RegExp = /^[1-9]\d{7}$/u;
const VENUE: RegExp = /^[0-9A-Z]{2}$/u;
const RACE: RegExp = /^\d{2}$/u;
const FAILURE: string = "Catalog race day list unavailable";

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const nullableString = (value: unknown): string | null => {
  if (value === null) return null;
  if (typeof value === "string") return value;
  throw new Error(FAILURE);
};

const requiredString = (value: unknown): string => {
  if (typeof value === "string" && value.length > 0) return value;
  throw new Error(FAILURE);
};

// The Catalog speaks camelCase; the populate pipeline consumes the jvd_ra/nvd_ra
// column names it used to read straight from Postgres.
const toRaceRow = (value: unknown, yyyymmdd: string): Record<string, unknown> => {
  if (!isRecord(value)) throw new Error(FAILURE);
  const source: unknown = value.source;
  const keibajoCode: string = requiredString(value.keibajoCode);
  const raceBango: string = requiredString(value.raceBango);
  if (
    (source !== "jra" && source !== "nar") ||
    value.kaisaiNen !== yyyymmdd.slice(0, 4) ||
    value.kaisaiTsukihi !== yyyymmdd.slice(4) ||
    !VENUE.test(keibajoCode) ||
    !RACE.test(raceBango)
  )
    throw new Error(FAILURE);
  return {
    hasso_jikoku: nullableString(value.hassoJikoku),
    kaisai_kai: nullableString(value.kaisaiKai),
    kaisai_nen: yyyymmdd.slice(0, 4),
    kaisai_nichime: nullableString(value.kaisaiNichime),
    kaisai_tsukihi: yyyymmdd.slice(4),
    keibajo_code: keibajoCode,
    kyosomei_hondai: nullableString(value.kyosomeiHondai),
    race_bango: raceBango,
    source,
  };
};

export const readCatalogRaceDayListRows = async (
  env: Env,
  yyyymmdd: string,
): Promise<Record<string, unknown>[]> => {
  const binding = env.R2_CATALOG;
  if (binding === undefined || !DATE.test(yyyymmdd)) throw new Error(FAILURE);
  const url: URL = new URL(ENDPOINT);
  url.searchParams.set("date", yyyymmdd);
  const response: Response = await binding.fetch(
    new Request(url, {
      method: "GET",
      redirect: "manual",
      signal: AbortSignal.timeout(TIMEOUT_MS),
    }),
  );
  if (response.status !== 200) {
    await response.body?.cancel();
    throw new Error(FAILURE);
  }
  const payload: unknown = await response.json();
  if (!isRecord(payload) || !Array.isArray(payload.races)) throw new Error(FAILURE);
  if (payload.races.length > MAX_RACES) throw new Error(FAILURE);
  return payload.races.map((race) => toRaceRow(race, yyyymmdd));
};
