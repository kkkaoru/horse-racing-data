// Run with: bun run --filter sync-realtime-data-hot test
import { expect, it, vi } from "vitest";
import { readCatalogRaceDayListRows } from "./catalog-race-day-list";
import type { Env } from "./types";

const race = {
  source: "jra",
  kaisaiNen: "2026",
  kaisaiTsukihi: "1213",
  keibajoCode: "H1",
  raceBango: "05",
  kaisaiKai: "1",
  kaisaiNichime: "2",
  kyosomeiHondai: "香港ヴァーズ",
  kyosomeiFukudai: null,
  gradeCode: "G1",
  kyosoShubetsuCode: "11",
  kyosoKigoCode: null,
  juryoShubetsuCode: "1",
  jockeyNames: [],
  kyosoJokenCode: "005",
  kyosoJokenMeisho: null,
  kyori: "2400",
  trackCode: "17",
  hassoJikoku: "1525",
  shussoTosu: "14",
};

const buildEnv = (fetch: ReturnType<typeof vi.fn>): Env =>
  ({ R2_CATALOG: { fetch } }) as unknown as Env;

const jsonResponse = (body: unknown): Response =>
  Response.json(body, { headers: { "cache-control": "no-store" } });

it("maps the catalog day list onto the jvd_ra column names populate consumes", async () => {
  const fetch = vi.fn(async (_request: Request) => jsonResponse({ races: [race] }));
  expect(await readCatalogRaceDayListRows(buildEnv(fetch), "20261213")).toStrictEqual([
    {
      source: "jra",
      kaisai_nen: "2026",
      kaisai_tsukihi: "1213",
      keibajo_code: "H1",
      race_bango: "05",
      kaisai_kai: "1",
      kaisai_nichime: "2",
      kyosomei_hondai: "香港ヴァーズ",
      hasso_jikoku: "1525",
    },
  ]);
  const request: Request | undefined = fetch.mock.calls[0]?.[0];
  expect(request?.url).toBe("https://pc-keiba-r2-catalog.internal/v1/race-day-list?date=20261213");
  expect(request?.method).toBe("GET");
  expect(request?.redirect).toBe("manual");
});

it("requires the catalog service binding", async () => {
  await expect(readCatalogRaceDayListRows({} as Env, "20261213")).rejects.toThrow(
    "Catalog race day list unavailable",
  );
});

it("rejects an invalid date before calling the catalog", async () => {
  const fetch = vi.fn();
  await expect(readCatalogRaceDayListRows(buildEnv(fetch), "2026121")).rejects.toThrow(
    "Catalog race day list unavailable",
  );
  expect(fetch).not.toHaveBeenCalled();
});

it("treats a non-200 response as unavailable", async () => {
  const fetch = vi.fn(async () => jsonResponse({ error: "Catalog race day list unavailable" }));
  await expect(readCatalogRaceDayListRows(buildEnv(fetch), "20261213")).rejects.toThrow(
    "Catalog race day list unavailable",
  );
});

it("rejects a malformed payload", async () => {
  const fetch = vi.fn(async () => jsonResponse({ races: "nope" }));
  await expect(readCatalogRaceDayListRows(buildEnv(fetch), "20261213")).rejects.toThrow(
    "Catalog race day list unavailable",
  );
});

it("rejects a day list beyond the row limit", async () => {
  const fetch = vi.fn(async () =>
    jsonResponse({ races: Array.from({ length: 4097 }, () => race) }),
  );
  await expect(readCatalogRaceDayListRows(buildEnv(fetch), "20261213")).rejects.toThrow(
    "Catalog race day list unavailable",
  );
});

it.each([
  { source: "unknown" },
  { kaisaiNen: "2025" },
  { kaisaiTsukihi: "1212" },
  { keibajoCode: "H01" },
  { keibajoCode: 5 },
  { raceBango: "5" },
  { hassoJikoku: 1525 },
])("rejects mismatched or malformed race %j", async (change) => {
  const fetch = vi.fn(async () => jsonResponse({ races: [{ ...race, ...change }] }));
  await expect(readCatalogRaceDayListRows(buildEnv(fetch), "20261213")).rejects.toThrow(
    "Catalog race day list unavailable",
  );
});

it("rejects a non-object race row", async () => {
  const fetch = vi.fn(async () => jsonResponse({ races: [null] }));
  await expect(readCatalogRaceDayListRows(buildEnv(fetch), "20261213")).rejects.toThrow(
    "Catalog race day list unavailable",
  );
});

it("keeps null optional fields as null", async () => {
  const fetch = vi.fn(async () =>
    jsonResponse({ races: [{ ...race, kaisaiKai: null, kaisaiNichime: null, hassoJikoku: null }] }),
  );
  expect(await readCatalogRaceDayListRows(buildEnv(fetch), "20261213")).toStrictEqual([
    {
      source: "jra",
      kaisai_nen: "2026",
      kaisai_tsukihi: "1213",
      keibajo_code: "H1",
      race_bango: "05",
      kaisai_kai: null,
      kaisai_nichime: null,
      kyosomei_hondai: "香港ヴァーズ",
      hasso_jikoku: null,
    },
  ]);
});
