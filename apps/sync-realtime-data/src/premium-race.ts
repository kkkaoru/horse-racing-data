import { formatError } from "./format-error";
import type { NarRaceSource } from "./types";

export interface PremiumRaceConfig {
  commentPathTemplate: string | null;
  cookie: string | null;
  dataTopPathTemplate: string | null;
  entryLinkPattern: string | null;
  narOrigin: string | null;
  narTopPathTemplate: string | null;
  origin: string | null;
  paddockFallbackPathTemplate: string | null;
  paddockPathTemplate: string | null;
  proxyBearer: string | null;
  proxyUrl: string | null;
  proxyUserId: string | null;
  responseCharset: string | null;
  sourceIdQueryKey: string;
  topPathTemplate: string | null;
  workPathTemplate: string | null;
}

export interface PremiumFetchAttempt {
  html: string;
  mode: "cookie" | "direct" | "proxy";
}

export interface PremiumRaceLink {
  entryUrl: string;
  sourceRaceId: string;
}

export interface PremiumTrainingReview {
  commentText: string | null;
  evaluationGrade: string | null;
  evaluationText: string | null;
  horseName: string | null;
  horseNumber: string;
  riderName: string | null;
  trainingDate: string;
}

export interface PremiumTrainingWorkout {
  commentText: string | null;
  course: string | null;
  courseDirection: string | null;
  evaluationGrade: string | null;
  evaluationText: string | null;
  horseName: string | null;
  horseNumber: string;
  lapTime10f: string | null;
  lapTime1f: string | null;
  lapTime2f: string | null;
  lapTime3f: string | null;
  lapTime4f: string | null;
  lapTime5f: string | null;
  lapTime6f: string | null;
  lapTime7f: string | null;
  lapTime8f: string | null;
  lapTime9f: string | null;
  riderName: string | null;
  timeGokei10f: string | null;
  timeGokei2f: string | null;
  timeGokei3f: string | null;
  timeGokei4f: string | null;
  timeGokei5f: string | null;
  timeGokei6f: string | null;
  timeGokei7f: string | null;
  timeGokei8f: string | null;
  timeGokei9f: string | null;
  tracenKubun: string | null;
  trainingDate: string;
  trainingTime: string;
  trainingType: string;
  workoutIndex: number;
}

export interface PremiumStableComment {
  commentText: string;
  evaluationGrade: number | null;
  evaluationText: string | null;
  frameNumber: string | null;
  horseName: string | null;
  horseNumber: string;
}

export interface PremiumPaddockBulletin {
  commentText: string | null;
  evaluationText: string | null;
  frameNumber: string | null;
  groupKey: "favorite" | "value";
  horseName: string | null;
  horseNumber: string;
}

export interface PremiumDataTopHorse {
  horseName: string | null;
  horseNumber: string;
  rank: number;
  reasons: string[];
}

export interface PremiumPaddockParseResult {
  authRequired: boolean;
  bulletins: PremiumPaddockBulletin[];
  pending: boolean;
  unavailable: boolean;
}

type EnvLike = {
  PREMIUM_RACE_COMMENT_PATH_TEMPLATE?: string;
  PREMIUM_RACE_COOKIE?: string;
  PREMIUM_RACE_DATA_TOP_AREA_CLASS?: string;
  PREMIUM_RACE_DATA_TOP_HORSE_LINK_CLASS?: string;
  PREMIUM_RACE_DATA_TOP_HORSE_NUMBER_CLASS?: string;
  PREMIUM_RACE_DATA_TOP_PATH_TEMPLATE?: string;
  PREMIUM_RACE_DATA_TOP_REASON_LIST_CLASS?: string;
  PREMIUM_RACE_ENTRY_LINK_PATTERN?: string;
  PREMIUM_RACE_NAR_ORIGIN?: string;
  PREMIUM_RACE_NAR_TOP_PATH_TEMPLATE?: string;
  PREMIUM_RACE_ORIGIN?: string;
  PREMIUM_RACE_PADDOCK_FALLBACK_PATH_TEMPLATE?: string;
  PREMIUM_RACE_PADDOCK_PATH_TEMPLATE?: string;
  PREMIUM_RACE_PROXY_BEARER?: string;
  PREMIUM_RACE_PROXY_URL?: string;
  PREMIUM_RACE_PROXY_USER_ID?: string;
  PREMIUM_RACE_RESPONSE_CHARSET?: string;
  PREMIUM_RACE_SOURCE_ID_QUERY_KEY?: string;
  PREMIUM_RACE_TOP_PATH_TEMPLATE?: string;
  PREMIUM_RACE_WORK_PATH_TEMPLATE?: string;
};

const HTML_ENTITY_MAP: Record<string, string> = {
  amp: "&",
  gt: ">",
  lt: "<",
  nbsp: " ",
  quot: '"',
};

export const BAN_EI_KEIBAJO_CODE = "83";

// 2026-06-28 (d72de7ca): restricted from "jra or non-Ban-ei nar" to "jra only"
// after NAR premium fetches were observed clogging the queue. 2026-07-04:
// restored to "jra or non-Ban-ei nar" now that the real failure mode is
// closed off from two directions: (1) isPremiumDataTopHtmlAuthorized rejects
// netkeiba's unauthenticated teaser page instead of silently persisting a
// fabricated pick, and (2) an unauthorized data-top fetch now feeds the
// existing auth-retry backoff (resolvePremiumRaceDataStatus / worker.ts),
// so a race that never authenticates gets retried at most once per hour
// instead of every planner cycle forever. Ban-ei stays excluded — the user
// deliberately excludes it from data-top coverage.
export const isPremiumRaceDataTarget = (
  race: Pick<NarRaceSource, "keibajoCode" | "source">,
): boolean =>
  race.source === "jra" || (race.source === "nar" && race.keibajoCode !== BAN_EI_KEIBAJO_CODE);

const DEFAULT_NAR_PREMIUM_ORIGIN = "https://nar.netkeiba.com";

export const getPremiumRaceConfig = (env: EnvLike): PremiumRaceConfig => ({
  commentPathTemplate: env.PREMIUM_RACE_COMMENT_PATH_TEMPLATE ?? null,
  cookie: env.PREMIUM_RACE_COOKIE ?? null,
  dataTopPathTemplate: env.PREMIUM_RACE_DATA_TOP_PATH_TEMPLATE ?? null,
  entryLinkPattern: env.PREMIUM_RACE_ENTRY_LINK_PATTERN ?? null,
  narOrigin: env.PREMIUM_RACE_NAR_ORIGIN ?? DEFAULT_NAR_PREMIUM_ORIGIN,
  narTopPathTemplate: env.PREMIUM_RACE_NAR_TOP_PATH_TEMPLATE ?? null,
  origin: env.PREMIUM_RACE_ORIGIN ?? null,
  paddockFallbackPathTemplate: env.PREMIUM_RACE_PADDOCK_FALLBACK_PATH_TEMPLATE ?? null,
  paddockPathTemplate: env.PREMIUM_RACE_PADDOCK_PATH_TEMPLATE ?? null,
  proxyBearer: env.PREMIUM_RACE_PROXY_BEARER ?? null,
  proxyUrl: env.PREMIUM_RACE_PROXY_URL ?? null,
  proxyUserId: env.PREMIUM_RACE_PROXY_USER_ID ?? null,
  responseCharset: env.PREMIUM_RACE_RESPONSE_CHARSET ?? null,
  sourceIdQueryKey: env.PREMIUM_RACE_SOURCE_ID_QUERY_KEY ?? "race_id",
  topPathTemplate: env.PREMIUM_RACE_TOP_PATH_TEMPLATE ?? null,
  workPathTemplate: env.PREMIUM_RACE_WORK_PATH_TEMPLATE ?? null,
});

export const hasPremiumRaceFetchConfig = (config: PremiumRaceConfig): boolean =>
  Boolean(config.origin);

export const renderPremiumTemplate = (template: string, params: Record<string, string>): string =>
  Object.entries(params).reduce(
    (current, [key, value]) => current.replaceAll(`{${key}}`, value),
    template,
  );

export const buildPremiumUrl = (
  config: PremiumRaceConfig,
  template: string | null,
  params: Record<string, string>,
  options: { source?: "jra" | "nar" } = {},
): string | null => {
  if (!template) {
    return null;
  }
  const origin = options.source === "nar" ? config.narOrigin : config.origin;
  if (!origin) {
    return null;
  }
  const path = renderPremiumTemplate(template, params);
  return new URL(path, origin).toString();
};

// netkeiba renders the `Icon_Account` class only when the visitor is
// signed in. Cookie-mode and proxy-mode both produce a "200 OK + valid
// HTML" response even when the session was rejected, so we pick the
// attempt whose body proves authentication instead of blindly trusting
// the first non-error attempt.
const PREMIUM_HTML_AUTHENTICATED_MARKER = "Icon_Account";

// A rejected cookie still answers 200 with valid HTML, but the body is the
// signed-out teaser and only the first three horses carry workouts. Callers
// that must cover every runner check this before trusting the page.
export const isAuthenticatedPremiumHtml = (html: string): boolean =>
  html.includes(PREMIUM_HTML_AUTHENTICATED_MARKER);

export const fetchPremiumHtml = async (
  config: PremiumRaceConfig,
  targetUrl: string,
): Promise<string> => {
  const attempts = await fetchPremiumHtmlAttempts(config, targetUrl);
  const authenticated = attempts.find((attempt) =>
    attempt.html.includes(PREMIUM_HTML_AUTHENTICATED_MARKER),
  );
  // fetchPremiumHtmlAttempts throws when no attempt succeeds, so attempts[0] is always defined here.
  return (authenticated ?? attempts[0]!).html;
};

export const fetchPremiumHtmlAttempts = async (
  config: PremiumRaceConfig,
  targetUrl: string,
): Promise<PremiumFetchAttempt[]> => {
  if (!hasPremiumRaceFetchConfig(config)) {
    throw new Error("premium race fetch config is incomplete");
  }
  const hasCookie = Boolean(config.cookie);
  const hasProxy = Boolean(config.proxyUrl && config.proxyUserId && config.proxyBearer);
  const attempts: Array<{
    headers: Record<string, string>;
    mode: PremiumFetchAttempt["mode"];
    url: string;
  }> = [];
  if (hasProxy) {
    const requestUrl = new URL(config.proxyUrl as string);
    requestUrl.searchParams.set("url", targetUrl);
    requestUrl.searchParams.set("user_id", config.proxyUserId as string);
    attempts.push({
      headers: { Authorization: `Bearer ${config.proxyBearer}` },
      mode: "proxy",
      url: requestUrl.toString(),
    });
  }
  if (hasCookie) {
    attempts.push({
      headers: { Cookie: config.cookie as string },
      mode: "cookie",
      url: targetUrl,
    });
  }
  attempts.push({ headers: {}, mode: "direct", url: targetUrl });

  const results: PremiumFetchAttempt[] = [];
  const errors: string[] = [];
  for (const attempt of attempts) {
    const response = await fetch(attempt.url, {
      headers: {
        ...attempt.headers,
        "User-Agent":
          "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125 Safari/537.36",
      },
    }).catch((error: unknown) => {
      errors.push(`${attempt.mode}: ${formatError(error)}`);
      return null;
    });
    if (!response?.ok) {
      errors.push(`${attempt.mode}: ${response ? response.status : "fetch_failed"}`);
      continue;
    }
    const buffer = await response.arrayBuffer();
    const charset = config.responseCharset ?? detectHtmlCharset(buffer) ?? "utf-8";
    const html = new TextDecoder(charset).decode(buffer);
    results.push({ html, mode: attempt.mode });
    // An authenticated page is final; skipping the remaining attempts saves netkeiba requests.
    if (html.includes(PREMIUM_HTML_AUTHENTICATED_MARKER)) {
      break;
    }
  }
  if (results.length === 0) {
    throw new Error(`premium race fetch failed: ${errors.join("; ")}`);
  }
  return results;
};

const detectHtmlCharset = (buffer: ArrayBuffer): string | null => {
  const head = String.fromCharCode(...new Uint8Array(buffer.slice(0, 1024)));
  const charset =
    head.match(/charset=["']?([a-z0-9_-]+)/iu)?.[1] ??
    head.match(/content=["'][^"']*charset=([a-z0-9_-]+)/iu)?.[1] ??
    null;
  return charset ? charset.toLowerCase() : null;
};

export const extractPremiumSourceRaceId = (
  value: string,
  sourceIdQueryKey: string,
): string | null => {
  try {
    return new URL(value, "https://local.invalid").searchParams.get(sourceIdQueryKey);
  } catch {
    return null;
  }
};

const cleanText = (value: string | null | undefined): string =>
  (value ?? "")
    .replace(/<script\b[^>]*>[\s\S]*?<\/script>/giu, " ")
    .replace(/<style\b[^>]*>[\s\S]*?<\/style>/giu, " ")
    .replace(/<!--[\s\S]*?-->/gu, " ")
    .replace(/<br\s*\/?>/giu, " ")
    .replace(/<[^>]*>/gu, "")
    .replace(/&([a-z]+);/giu, (_, key: string) => HTML_ENTITY_MAP[key.toLowerCase()] ?? "")
    .replace(/&#(\d+);/gu, (_, key: string) => String.fromCodePoint(Number(key)))
    .replace(/\s+/gu, " ")
    .trim();

const normalizeHorseNumber = (value: string | null | undefined): string | null => {
  const text = cleanText(value).replace(/[^\d]/gu, "");
  if (!text) {
    return null;
  }
  const parsed = Number(text);
  return Number.isInteger(parsed) && parsed > 0 ? String(parsed) : null;
};

const escapeRegExp = (value: string): string => value.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&");

const stripHtmlComments = (value: string): string => value.replace(/<!--[\s\S]*?-->/gu, " ");

const extractClassCell = (row: string, className: string | null | undefined): string | null => {
  if (!className) {
    return null;
  }
  const classPattern = className.endsWith("*")
    ? `${escapeRegExp(className.slice(0, -1))}[^"']*`
    : `\\b${escapeRegExp(className)}\\b`;
  return (
    row.match(
      new RegExp(
        `<(?:td|th|div|span|p)[^>]*class=["'][^"']*${classPattern}[^"']*["'][^>]*>([\\s\\S]*?)<\\/(?:td|th|div|span|p)>`,
        "iu",
      ),
    )?.[1] ?? null
  );
};

const extractRowsByClass = (html: string, className: string | null | undefined): string[] => {
  if (className === "*") {
    return Array.from(html.matchAll(/<tr[^>]*>([\s\S]*?)<\/tr>/giu)).map((match) => match[1]!);
  }
  if (!className) {
    return [];
  }
  const escaped = escapeRegExp(className);
  return Array.from(
    html.matchAll(
      new RegExp(
        `<tr[^>]*class=["'][^"']*\\b${escaped}\\b[^"']*["'][^>]*>([\\s\\S]*?)<\\/tr>`,
        "giu",
      ),
    ),
  ).map((match) => match[1]!);
};

const extractTableCells = (row: string): string[] =>
  Array.from(row.matchAll(/<td\b[^>]*>([\s\S]*?)<\/td>/giu)).map((match) => match[0]!);

const findCellIndexByClass = (cells: string[], className: string | null | undefined): number => {
  if (!className) {
    return -1;
  }
  const classPattern = className.endsWith("*")
    ? `${escapeRegExp(className.slice(0, -1))}[^"']*`
    : `\\b${escapeRegExp(className)}\\b`;
  return cells.findIndex((cell) =>
    new RegExp(`class=["'][^"']*${classPattern}[^"']*["']`, "iu").test(cell),
  );
};

const extractRelativeCellText = (
  row: string,
  anchorClassName: string | null | undefined,
  offset: number,
): string => {
  const cells = extractTableCells(row);
  const anchorIndex = findCellIndexByClass(cells, anchorClassName);
  if (anchorIndex < 0) {
    return "";
  }
  return cleanText(cells[anchorIndex + offset] ?? null);
};

const extractTablesByClass = (
  html: string,
  className: string | null | undefined,
): { before: string; fullHtml: string; html: string }[] => {
  if (!className) {
    return [];
  }
  const escaped = escapeRegExp(className);
  const matches = Array.from(
    html.matchAll(
      new RegExp(
        `<table[^>]*class=["'][^"']*\\b${escaped}\\b[^"']*["'][^>]*>([\\s\\S]*?)<\\/table>`,
        "giu",
      ),
    ),
  );
  return matches.map((match, index) => {
    const startIndex = match.index!;
    const previousEnd =
      index === 0
        ? Math.max(0, startIndex - 1200)
        : matches[index - 1]!.index! + matches[index - 1]![0].length;
    return {
      before: html.slice(previousEnd, startIndex),
      fullHtml: match[0]!,
      html: match[1]!,
    };
  });
};

const extractTableCellRows = (html: string): string[][] =>
  Array.from(html.matchAll(/<tr[^>]*>([\s\S]*?)<\/tr>/giu))
    .map((rowMatch) =>
      Array.from(rowMatch[1]!.matchAll(/<(?:td|th)[^>]*>([\s\S]*?)<\/(?:td|th)>/giu))
        .map((cellMatch) => cleanText(cellMatch[1]))
        .filter((cell) => cell !== ""),
    )
    .filter((cells) => cells.length > 0);

const extractRawTableCellRows = (html: string): { html: string; text: string }[][] =>
  Array.from(html.matchAll(/<tr[^>]*>([\s\S]*?)<\/tr>/giu))
    .map((rowMatch) =>
      Array.from(rowMatch[1]!.matchAll(/<(?:td|th)[^>]*>([\s\S]*?)<\/(?:td|th)>/giu)).map(
        (cellMatch) => ({
          html: cellMatch[1]!,
          text: cleanText(cellMatch[1]),
        }),
      ),
    )
    .filter((cells) => cells.some((cell) => cell.text || cell.html));

const DEFAULT_PADDOCK_TABLE_CLASS = "Paddock_Table";

const parsePaddockEvaluationText = (html: string, text: string): string | null =>
  cleanText(html.match(/\bRank_([A-Z])\b/u)?.[1] ?? text) || null;

const parsePremiumPaddockRowFromCells = (
  row: string,
  groupKey: PremiumPaddockBulletin["groupKey"],
): PremiumPaddockBulletin | null => {
  const cells = extractRawTableCellRows(`<tr>${row}</tr>`)[0] ?? [];
  const horseNumber = normalizeHorseNumber(cells[1]?.text);
  if (!horseNumber) {
    return null;
  }
  return {
    commentText: cleanText(cells[4]?.html) || null,
    evaluationText: parsePaddockEvaluationText(cells[3]?.html ?? "", cells[3]?.text ?? ""),
    frameNumber: normalizeHorseNumber(cells[0]?.text),
    groupKey,
    horseName: cleanText(cells[2]?.html) || null,
    horseNumber,
  };
};

const extractStableEvaluationGrade = (
  row: string,
  className: string | null | undefined,
): number | null => {
  const evaluationCell = extractClassCell(row, className);
  const mark = evaluationCell?.match(/Icon_Mark_0([123])\b/u)?.[1] ?? null;
  return mark ? Number(mark) : null;
};

const extractStableEvaluationGradeFromCells = (
  cells: { html: string; text: string }[],
): number | null => {
  const mark = cells
    .map((cell) => cell.html)
    .join(" ")
    .match(/Icon_Mark_0([123])\b/u)?.[1];
  return mark ? Number(mark) : null;
};

export const discoverPremiumRaceLinks = (
  html: string,
  config: PremiumRaceConfig,
): PremiumRaceLink[] => {
  const pattern =
    config.entryLinkPattern ??
    `href=["']([^"']*\\?(?:[^"']*&)?${escapeRegExp(config.sourceIdQueryKey)}=\\d+[^"']*)["']`;
  const links = Array.from(html.matchAll(new RegExp(pattern, "giu")))
    .map((match) => match[1])
    .filter((value): value is string => Boolean(value))
    .map((href) => {
      const entryUrl = config.origin ? new URL(href, config.origin).toString() : href;
      const sourceRaceId = extractPremiumSourceRaceId(entryUrl, config.sourceIdQueryKey);
      return sourceRaceId ? { entryUrl, sourceRaceId } : null;
    })
    .filter((link): link is PremiumRaceLink => link !== null);
  return Array.from(new Map(links.map((link) => [link.sourceRaceId, link])).values());
};

export const buildJraPremiumSourceRaceId = (
  race: Pick<
    NarRaceSource,
    "kaisaiKai" | "kaisaiNichime" | "kaisaiNen" | "keibajoCode" | "raceBango" | "source"
  >,
): string | null => {
  if (race.source !== "jra" || !race.kaisaiKai || !race.kaisaiNichime) {
    return null;
  }
  return `${race.kaisaiNen}${race.keibajoCode}${race.kaisaiKai}${race.kaisaiNichime}${race.raceBango.padStart(2, "0")}`;
};

// netkeiba NAR `race_id` is `YYYY` + venue(2) + `MMDD`(4) + race(2) — 12 digits.
// Sample observed: `202554110906` = 2025 / 高知(54) / 11-09 / R06. Ban-ei
// (keibajo 83) deliberately stays out: the user excludes it from data-top
// coverage.
export const buildNarPremiumSourceRaceId = (
  race: Pick<NarRaceSource, "kaisaiNen" | "kaisaiTsukihi" | "keibajoCode" | "raceBango" | "source">,
): string | null => {
  if (race.source !== "nar" || race.keibajoCode === BAN_EI_KEIBAJO_CODE) {
    return null;
  }
  if (!/^\d{4}$/.test(race.kaisaiTsukihi)) {
    return null;
  }
  return `${race.kaisaiNen}${race.keibajoCode}${race.kaisaiTsukihi}${race.raceBango.padStart(2, "0")}`;
};

export const buildPremiumRaceLinkFromRace = (
  race: NarRaceSource,
  config: PremiumRaceConfig,
): PremiumRaceLink | null => {
  const sourceRaceId = buildJraPremiumSourceRaceId(race) ?? buildNarPremiumSourceRaceId(race);
  if (!sourceRaceId) {
    return null;
  }
  const entryUrl =
    buildPremiumUrl(
      config,
      config.dataTopPathTemplate,
      { sourceRaceId },
      { source: race.source },
    ) ??
    buildPremiumUrl(config, config.workPathTemplate, { sourceRaceId }, { source: race.source }) ??
    `${config.sourceIdQueryKey}=${sourceRaceId}`;
  return { entryUrl, sourceRaceId };
};

export const sourceRaceIdCandidates = (race: NarRaceSource): string[] => {
  const jraId = buildJraPremiumSourceRaceId(race);
  const narId = buildNarPremiumSourceRaceId(race);
  return [
    ...(jraId ? [jraId] : []),
    ...(narId ? [narId] : []),
    `${race.kaisaiNen}${race.keibajoCode}${race.raceBango}`,
    `${race.kaisaiNen}${race.keibajoCode}${race.raceBango.replace(/^0+/u, "")}`,
  ];
};

export const matchPremiumLinkToRace = (
  links: PremiumRaceLink[],
  race: NarRaceSource,
): PremiumRaceLink | null => {
  const raceNumber = race.raceBango.replace(/^0+/u, "");
  return (
    links.find((link) =>
      sourceRaceIdCandidates(race).some((item) => link.sourceRaceId.endsWith(item)),
    ) ??
    links.find((link) => link.sourceRaceId.endsWith(race.raceBango)) ??
    links.find((link) => link.sourceRaceId.endsWith(raceNumber)) ??
    null
  );
};

const extractFirstClassCell = (row: string, classNames: readonly string[]): string | null => {
  for (const className of classNames) {
    const cell = extractClassCell(row, className);
    if (cell !== null) {
      return cell;
    }
  }
  return null;
};

const extractConfiguredOrDefaultClassCell = (
  row: string,
  configuredClass: string | undefined,
  defaultClasses: readonly string[],
): string | null =>
  configuredClass
    ? extractClassCell(row, configuredClass)
    : extractFirstClassCell(row, defaultClasses);

export const parsePremiumTrainingReviews = (
  html: string,
  env: {
    PREMIUM_RACE_WORK_COMMENT_CLASS?: string;
    PREMIUM_RACE_WORK_DATE_CLASS?: string;
    PREMIUM_RACE_WORK_GRADE_CLASS?: string;
    PREMIUM_RACE_WORK_HORSE_NAME_CLASS?: string;
    PREMIUM_RACE_WORK_HORSE_NUMBER_CLASS?: string;
    PREMIUM_RACE_WORK_RIDER_CLASS?: string;
    PREMIUM_RACE_WORK_ROW_CLASS?: string;
    PREMIUM_RACE_WORK_TEXT_CLASS?: string;
  },
): PremiumTrainingReview[] => {
  const rows = extractRowsByClass(html, env.PREMIUM_RACE_WORK_ROW_CLASS ?? "*");
  const reviews: PremiumTrainingReview[] = [];
  let currentHorse: {
    actionComment: string | null;
    horseName: string | null;
    horseNumber: string;
  } | null = null;

  for (const row of rows) {
    const rowHorseNumber = normalizeHorseNumber(
      extractConfiguredOrDefaultClassCell(row, env.PREMIUM_RACE_WORK_HORSE_NUMBER_CLASS, [
        "Umaban",
        "Horse_Number",
      ]),
    );
    if (rowHorseNumber) {
      currentHorse = {
        actionComment:
          cleanText(
            extractConfiguredOrDefaultClassCell(row, env.PREMIUM_RACE_WORK_COMMENT_CLASS, [
              "Training_Comment",
              "Comment",
            ]),
          ) || null,
        horseName:
          cleanText(
            extractConfiguredOrDefaultClassCell(row, env.PREMIUM_RACE_WORK_HORSE_NAME_CLASS, [
              "Horse_Name",
              "HorseName",
            ]),
          ) || null,
        horseNumber: rowHorseNumber,
      };
    }

    const horseNumber = rowHorseNumber ?? currentHorse?.horseNumber ?? null;
    const trainingDate = cleanText(
      extractConfiguredOrDefaultClassCell(row, env.PREMIUM_RACE_WORK_DATE_CLASS, [
        "Date",
        "Training_Day",
        "TrainingDate",
      ]),
    );
    const evaluationText = cleanText(
      extractConfiguredOrDefaultClassCell(row, env.PREMIUM_RACE_WORK_TEXT_CLASS, [
        "Training_Critic",
        "EvaluationText",
      ]),
    );
    const evaluationGrade =
      cleanText(
        extractConfiguredOrDefaultClassCell(row, env.PREMIUM_RACE_WORK_GRADE_CLASS, [
          "EvaluationGrade",
        ]),
      ) ||
      cleanText(
        row.match(
          /<(?:td|span)\b[^>]*class=["'][^"']*\bRank_[^"']*["'][^>]*>([\s\S]*?)<\/(?:td|span)>/iu,
        )?.[1],
      );
    const riderName =
      cleanText(
        extractConfiguredOrDefaultClassCell(row, env.PREMIUM_RACE_WORK_RIDER_CLASS, [
          "Rider",
          "TrainingRider",
        ]),
      ) || extractRelativeCellText(row, env.PREMIUM_RACE_WORK_DATE_CLASS, 3);
    if (!horseNumber || (!trainingDate && !evaluationText && !evaluationGrade && !riderName)) {
      continue;
    }
    reviews.push({
      commentText:
        cleanText(
          extractConfiguredOrDefaultClassCell(row, env.PREMIUM_RACE_WORK_COMMENT_CLASS, [
            "Training_Comment",
            "Comment",
          ]),
        ) ||
        currentHorse?.actionComment ||
        null,
      evaluationGrade: evaluationGrade || null,
      evaluationText: evaluationText || null,
      horseName:
        cleanText(
          extractConfiguredOrDefaultClassCell(row, env.PREMIUM_RACE_WORK_HORSE_NAME_CLASS, [
            "Horse_Name",
            "HorseName",
          ]),
        ) ||
        currentHorse?.horseName ||
        null,
      horseNumber,
      riderName: riderName || null,
      trainingDate,
    });
  }

  return reviews;
};

// JVD stores workout times as integer tenths of a second (82.4s => "0824",
// 12.3s => "123"). Normalizing at ingestion keeps the fallback payload
// directly compatible with the viewer's existing Training contract.
const normalizeNetkeibaTime = (
  value: string | null | undefined,
  padAsTotal = false,
): string | null => {
  const text = cleanText(value).replace(/[()秒]/gu, "");
  const match = text.match(/\d+(?:\.\d)?/u)?.[0];
  if (!match) {
    return null;
  }
  const tenths = Math.round(Number(match) * 10);
  if (!Number.isFinite(tenths) || tenths <= 0) {
    return null;
  }
  return String(tenths).padStart(padAsTotal || tenths >= 1000 ? 4 : 3, "0");
};

const normalizeNetkeibaTrainingDate = (value: string, raceDate: string): string => {
  const fullDate = value.match(/(\d{4})\D+(\d{1,2})\D+(\d{1,2})/u);
  if (fullDate) {
    return `${fullDate[1]}${fullDate[2]!.padStart(2, "0")}${fullDate[3]!.padStart(2, "0")}`;
  }
  const monthDay = value.match(/(\d{1,2})\D+(\d{1,2})/u);
  if (!monthDay) {
    return value;
  }
  const raceYear = Number(raceDate.slice(0, 4));
  const raceMonth = Number(raceDate.slice(4, 6));
  const trainingMonth = Number(monthDay[1]);
  const year = raceMonth === 1 && trainingMonth === 12 ? raceYear - 1 : raceYear;
  return `${year}${monthDay[1]!.padStart(2, "0")}${monthDay[2]!.padStart(2, "0")}`;
};

const extractNetkeibaTimeList = (
  row: string,
): { laps: Map<number, string>; totals: Map<number, string> } => {
  const listHtml =
    row.match(
      /<ul\b[^>]*class=["'][^"']*\bTrainingTimeDataList\b[^"']*["'][^>]*>([\s\S]*?)<\/ul>/iu,
    )?.[1] ?? null;
  if (!listHtml) {
    return { laps: new Map(), totals: new Map() };
  }
  const items = Array.from(listHtml.matchAll(/<li\b[^>]*>([\s\S]*?)<\/li>/giu)).map(
    (match) => match[1]!,
  );
  const laps = new Map<number, string>();
  const totals = new Map<number, string>();
  items.forEach((item, index) => {
    const furlong = items.length - index;
    const lapHtml = extractFirstClassCell(item, ["RapTime", "LapTime"]);
    const lap = normalizeNetkeibaTime(lapHtml);
    const total = normalizeNetkeibaTime(lapHtml ? item.replace(lapHtml, "") : item, true);
    if (lap) {
      laps.set(furlong, lap);
    }
    if (furlong > 1 && total) {
      totals.set(furlong, total);
    }
  });
  return { laps, totals };
};

const extractNetkeibaNamedTime = (
  row: string,
  kind: "lap" | "total",
  furlong: number,
): string | null => {
  const prefix = kind === "lap" ? "Lap" : "Time";
  const camelPrefix = kind === "lap" ? "lapTime" : "timeGokei";
  return normalizeNetkeibaTime(
    extractFirstClassCell(row, [
      `${prefix}${furlong}F`,
      `${prefix}${furlong}f`,
      `${camelPrefix}${furlong}f`,
      kind === "total" ? `${furlong}F` : `Rap${furlong}F`,
    ]),
    kind === "total",
  );
};

export const parseNetkeibaTrainingWorkouts = (
  html: string,
  raceDate: string,
): PremiumTrainingWorkout[] => {
  const workouts: PremiumTrainingWorkout[] = [];
  const workoutCounts = new Map<string, number>();
  let currentHorse: {
    commentText: string | null;
    evaluationGrade: string | null;
    evaluationText: string | null;
    horseName: string | null;
    horseNumber: string;
  } | null = null;

  for (const row of extractRowsByClass(html, "*")) {
    const rowHorseNumber = normalizeHorseNumber(
      extractFirstClassCell(row, ["Umaban", "Horse_Number"]),
    );
    if (rowHorseNumber) {
      currentHorse = {
        commentText: cleanText(extractFirstClassCell(row, ["Training_Comment", "Comment"])) || null,
        evaluationGrade:
          cleanText(
            row.match(
              /<(?:td|span)\b[^>]*class=["'][^"']*\bRank_[^"']*["'][^>]*>([\s\S]*?)<\/(?:td|span)>/iu,
            )?.[1],
          ) || null,
        evaluationText:
          cleanText(extractFirstClassCell(row, ["Training_Critic", "EvaluationText"])) || null,
        horseName: cleanText(extractFirstClassCell(row, ["Horse_Name", "HorseName"])) || null,
        horseNumber: rowHorseNumber,
      };
    }
    if (!currentHorse) {
      continue;
    }
    const dateText = cleanText(
      extractFirstClassCell(row, ["Date", "Training_Day", "TrainingDate"]),
    );
    const namedTimes = Array.from({ length: 10 }, (_, index) => 10 - index).map((furlong) => ({
      furlong,
      lap: extractNetkeibaNamedTime(row, "lap", furlong),
      total: furlong === 1 ? null : extractNetkeibaNamedTime(row, "total", furlong),
    }));
    const listTimes = extractNetkeibaTimeList(row);
    const hasTimes =
      namedTimes.some(({ lap, total }) => Boolean(lap || total)) || listTimes.laps.size > 0;
    if (!dateText || !hasTimes) {
      continue;
    }
    const placeText = cleanText(
      extractFirstClassCell(row, ["Course", "TrainingCourse", "Training_Place"]),
    );
    const workoutIndex = (workoutCounts.get(currentHorse.horseNumber) ?? 0) + 1;
    workoutCounts.set(currentHorse.horseNumber, workoutIndex);
    const time = (furlong: number, kind: "lap" | "total"): string | null => {
      const named = namedTimes.find((item) => item.furlong === furlong);
      return kind === "lap"
        ? (named?.lap ?? listTimes.laps.get(furlong) ?? null)
        : (named?.total ?? listTimes.totals.get(furlong) ?? null);
    };
    workouts.push({
      commentText: currentHorse.commentText,
      course: placeText || null,
      courseDirection:
        cleanText(extractFirstClassCell(row, ["CourseDirection", "Babamawari"])) || null,
      evaluationGrade: currentHorse.evaluationGrade,
      evaluationText: currentHorse.evaluationText,
      horseName: currentHorse.horseName,
      horseNumber: currentHorse.horseNumber,
      lapTime10f: time(10, "lap"),
      lapTime1f: time(1, "lap"),
      lapTime2f: time(2, "lap"),
      lapTime3f: time(3, "lap"),
      lapTime4f: time(4, "lap"),
      lapTime5f: time(5, "lap"),
      lapTime6f: time(6, "lap"),
      lapTime7f: time(7, "lap"),
      lapTime8f: time(8, "lap"),
      lapTime9f: time(9, "lap"),
      riderName: cleanText(extractFirstClassCell(row, ["Rider", "TrainingRider"])) || null,
      timeGokei10f: time(10, "total"),
      timeGokei2f: time(2, "total"),
      timeGokei3f: time(3, "total"),
      timeGokei4f: time(4, "total"),
      timeGokei5f: time(5, "total"),
      timeGokei6f: time(6, "total"),
      timeGokei7f: time(7, "total"),
      timeGokei8f: time(8, "total"),
      timeGokei9f: time(9, "total"),
      tracenKubun: cleanText(extractFirstClassCell(row, ["Tracen", "TracenKubun"])) || null,
      trainingDate: normalizeNetkeibaTrainingDate(dateText, raceDate),
      trainingTime: cleanText(extractFirstClassCell(row, ["TrainingTime", "TimeOfDay"])),
      trainingType:
        cleanText(extractFirstClassCell(row, ["TrainingType", "CourseType"])) || placeText || "-",
      workoutIndex,
    });
  }
  return workouts;
};

const compareNetkeibaTrainingWorkouts = (
  left: PremiumTrainingWorkout,
  right: PremiumTrainingWorkout,
): number => {
  if (left.horseNumber !== right.horseNumber) {
    return left.horseNumber.localeCompare(right.horseNumber);
  }
  if (left.trainingDate !== right.trainingDate) {
    return left.trainingDate.localeCompare(right.trainingDate);
  }
  return left.workoutIndex - right.workoutIndex;
};

const netkeibaTrainingWorkoutSignature = (workout: PremiumTrainingWorkout): string =>
  JSON.stringify({
    course: workout.course,
    horseNumber: workout.horseNumber,
    lapTime1f: workout.lapTime1f,
    timeGokei4f: workout.timeGokei4f,
    trainingDate: workout.trainingDate,
    trainingTime: workout.trainingTime,
    trainingType: workout.trainingType,
  });

export const mergeNetkeibaTrainingWorkouts = (
  groups: ReadonlyArray<ReadonlyArray<PremiumTrainingWorkout>>,
): PremiumTrainingWorkout[] => {
  const unique = new Map<string, PremiumTrainingWorkout>();
  groups.flat().map((workout) => {
    const key = netkeibaTrainingWorkoutSignature(workout);
    if (!unique.has(key)) unique.set(key, workout);
  });
  const counts = new Map<string, number>();
  return [...unique.values()].toSorted(compareNetkeibaTrainingWorkouts).map((workout) => {
    const workoutIndex = (counts.get(workout.horseNumber) ?? 0) + 1;
    counts.set(workout.horseNumber, workoutIndex);
    return { ...workout, workoutIndex };
  });
};

export const parsePremiumStableComments = (
  html: string,
  env: {
    PREMIUM_RACE_COMMENT_LABEL_EVALUATION?: string;
    PREMIUM_RACE_COMMENT_LABEL_FRAME?: string;
    PREMIUM_RACE_COMMENT_LABEL_HORSE_NAME?: string;
    PREMIUM_RACE_COMMENT_LABEL_HORSE_NUMBER?: string;
    PREMIUM_RACE_COMMENT_LABEL_TEXT?: string;
    PREMIUM_RACE_COMMENT_ROW_CLASS?: string;
  },
): PremiumStableComment[] => {
  const classBasedRows = extractRowsByClass(html, env.PREMIUM_RACE_COMMENT_ROW_CLASS)
    .map((row): PremiumStableComment | null => {
      const horseNumber = normalizeHorseNumber(
        extractClassCell(row, env.PREMIUM_RACE_COMMENT_LABEL_HORSE_NUMBER),
      );
      const commentText = cleanText(extractClassCell(row, env.PREMIUM_RACE_COMMENT_LABEL_TEXT));
      if (!horseNumber || !commentText) {
        return null;
      }
      return {
        commentText,
        evaluationGrade: extractStableEvaluationGrade(
          row,
          env.PREMIUM_RACE_COMMENT_LABEL_EVALUATION,
        ),
        evaluationText:
          cleanText(extractClassCell(row, env.PREMIUM_RACE_COMMENT_LABEL_EVALUATION)) || null,
        frameNumber: normalizeHorseNumber(
          extractClassCell(row, env.PREMIUM_RACE_COMMENT_LABEL_FRAME),
        ),
        horseName:
          cleanText(extractClassCell(row, env.PREMIUM_RACE_COMMENT_LABEL_HORSE_NAME)) || null,
        horseNumber,
      };
    })
    .filter((row): row is PremiumStableComment => row !== null);
  if (classBasedRows.length > 0) {
    return classBasedRows;
  }

  return extractRawTableCellRows(html)
    .map((cells): PremiumStableComment | null => {
      const textCells = cells.map((cell) => cell.text);
      const nonEmptyTextCells = textCells.filter((cell) => cell !== "");
      const horseNumber =
        normalizeHorseNumber(textCells[1]) ??
        normalizeHorseNumber(textCells[2]) ??
        normalizeHorseNumber(nonEmptyTextCells[1]);
      const commentText =
        cleanText(textCells[3]) || cleanText(textCells[4]) || cleanText(nonEmptyTextCells[3]);
      if (!horseNumber || !commentText || commentText === "コメント") {
        return null;
      }
      return {
        commentText,
        evaluationGrade: extractStableEvaluationGradeFromCells(cells),
        evaluationText: cleanText(textCells[4]) || null,
        frameNumber:
          normalizeHorseNumber(textCells[0]) ?? normalizeHorseNumber(nonEmptyTextCells[0]),
        horseName: cleanText(textCells[2]) || cleanText(nonEmptyTextCells[2]) || null,
        horseNumber,
      };
    })
    .filter((row): row is PremiumStableComment => row !== null);
};

const PREMIUM_STABLE_COMMENT_FULL_TABLE_CLASS = "Comment_Table_Show_All";

export const isPremiumStableCommentHtmlAuthorized = (html: string): boolean =>
  html.includes(PREMIUM_STABLE_COMMENT_FULL_TABLE_CLASS);

// netkeiba serves an unauthenticated "sign up for premium" teaser page from the
// data-top URL that structurally contains exactly one <dl> block matching
// parsePremiumDataTopHorses's pattern, so a naive parse silently stores one
// fabricated horse pick instead of the real 2-3 picks. Production data
// (2026-05-31 through 2026-06-28, NAR): 1000/1000 unauthenticated fetches carried
// both teaser markers below and never Icon_Account; all 558 authenticated
// fetches (JRA + NAR, 2026-05-25 through 2026-06-28) carried Icon_Account and
// neither teaser marker. Require the positive marker and reject both negative
// ones so a future teaser-page redesign that drops one marker still trips this.
const PREMIUM_DATA_TOP_TEASER_DUMMY_BOX_MARKER = "DummyBox";
const PREMIUM_DATA_TOP_TEASER_REGIST_BOX_MARKER = "Premium_Regist_Box";

export const isPremiumDataTopHtmlAuthorized = (html: string): boolean =>
  html.includes(PREMIUM_HTML_AUTHENTICATED_MARKER) &&
  !html.includes(PREMIUM_DATA_TOP_TEASER_DUMMY_BOX_MARKER) &&
  !html.includes(PREMIUM_DATA_TOP_TEASER_REGIST_BOX_MARKER);

// A login-only page has both gate strings and no account marker. The same strings can
// also occur in authenticated page chrome, so text alone is not proof that the selected
// proxy/cookie response is unauthenticated.
const PREMIUM_LOGIN_PROMPT_MARKER_PRIMARY = "プレミアムサービス";
const PREMIUM_LOGIN_PROMPT_MARKER_SECONDARY = "登録でご覧になれます";

export const detectPremiumLoginPrompt = (html: string): boolean =>
  !html.includes(PREMIUM_HTML_AUTHENTICATED_MARKER) &&
  html.includes(PREMIUM_LOGIN_PROMPT_MARKER_PRIMARY) &&
  html.includes(PREMIUM_LOGIN_PROMPT_MARKER_SECONDARY);

// Worker reads the previous fetch state's message JSON to lift the auth-retry
// counter so we cap how many times we re-queue the same race while the proxy
// session is broken. Keep the parse defensive so legacy non-JSON messages
// (older error strings) do not crash the handler.
interface PremiumStateMessageShape {
  authRetryCount: number;
}

export const parsePremiumStateMessage = (message: string | null): PremiumStateMessageShape => {
  if (!message) {
    return { authRetryCount: 0 };
  }
  const parsed = safeParseJson(message);
  if (!parsed || typeof parsed !== "object") {
    return { authRetryCount: 0 };
  }
  const candidate = (parsed as Record<string, unknown>).authRetryCount;
  return {
    authRetryCount: typeof candidate === "number" && Number.isFinite(candidate) ? candidate : 0,
  };
};

const safeParseJson = (value: string): unknown => {
  try {
    return JSON.parse(value);
  } catch {
    return null;
  }
};

export const summarizePremiumStableCommentHtml = (
  html: string,
): {
  cellRowCount: number;
  textSample: string;
  samples: string[][];
} => {
  const cellRows = extractTableCellRows(html);
  return {
    cellRowCount: cellRows.length,
    textSample: cleanText(html).slice(0, 1200),
    samples: cellRows
      .filter((cells) => cells.some((cell) => cell.length > 0))
      .slice(0, 12)
      .map((cells) => cells.slice(0, 8).map((cell) => cell.slice(0, 80))),
  };
};

// className is always supplied with a non-empty fallback at the call site, so accepting null/undefined here would be dead defensive code.
const extractAreaHtml = (html: string, className: string): string | null => {
  const escaped = escapeRegExp(className);
  return (
    html.match(
      new RegExp(
        `<div[^>]*class=["'][^"']*\\b${escaped}\\b[^"']*["'][^>]*>([\\s\\S]*?)<\\/div>`,
        "iu",
      ),
    )?.[1] ?? null
  );
};

export const parsePremiumDataTopHorses = (
  html: string,
  env: {
    PREMIUM_RACE_DATA_TOP_AREA_CLASS?: string;
    PREMIUM_RACE_DATA_TOP_HORSE_LINK_CLASS?: string;
    PREMIUM_RACE_DATA_TOP_HORSE_NUMBER_CLASS?: string;
    PREMIUM_RACE_DATA_TOP_REASON_LIST_CLASS?: string;
  },
): PremiumDataTopHorse[] => {
  const areaHtml = extractAreaHtml(
    html,
    env.PREMIUM_RACE_DATA_TOP_AREA_CLASS ?? "DataPickupHorseArea",
  );
  if (!areaHtml) {
    return [];
  }
  const horseNumberClass = env.PREMIUM_RACE_DATA_TOP_HORSE_NUMBER_CLASS ?? "Umaban_Num";
  const horseLinkClass = env.PREMIUM_RACE_DATA_TOP_HORSE_LINK_CLASS ?? "data_top_horse_link";
  const reasonListClass = env.PREMIUM_RACE_DATA_TOP_REASON_LIST_CLASS ?? "PickupDataBox";
  const horseNumberPattern = escapeRegExp(horseNumberClass);
  const horseLinkPattern = escapeRegExp(horseLinkClass);
  const reasonListPattern = escapeRegExp(reasonListClass);

  return Array.from(areaHtml.matchAll(/<dl\b[^>]*>([\s\S]*?)<\/dl>/giu))
    .map((match, index): PremiumDataTopHorse | null => {
      const block = match[1]!;
      const horseNumber = normalizeHorseNumber(
        block.match(
          new RegExp(
            `<(?:span|td|div)[^>]*class=["'][^"']*\\b${horseNumberPattern}\\b[^"']*["'][^>]*>([\\s\\S]*?)<\\/(?:span|td|div)>`,
            "iu",
          ),
        )?.[1],
      );
      const horseName =
        cleanText(
          block.match(
            new RegExp(
              `<a[^>]*class=["'][^"']*\\b${horseLinkPattern}\\b[^"']*["'][^>]*>([\\s\\S]*?)<\\/a>`,
              "iu",
            ),
          )?.[1],
        ) || null;
      const reasonBlock =
        block.match(
          new RegExp(
            `<dd[^>]*class=["'][^"']*\\b${reasonListPattern}\\b[^"']*["'][^>]*>([\\s\\S]*?)<\\/dd>`,
            "iu",
          ),
        )?.[1] ?? "";
      const reasons = Array.from(reasonBlock.matchAll(/<li\b[^>]*>([\s\S]*?)<\/li>/giu))
        .map((reasonMatch) => cleanText(reasonMatch[1]))
        .filter((reason) => reason.length > 0);
      if (!horseNumber || reasons.length === 0) {
        return null;
      }
      return {
        horseName,
        horseNumber,
        rank: index + 1,
        reasons,
      };
    })
    .filter((row): row is PremiumDataTopHorse => row !== null);
};

export const parsePremiumPaddockBulletins = (
  html: string,
  env: {
    PREMIUM_RACE_PADDOCK_GROUP_FAVORITE_LABEL?: string;
    PREMIUM_RACE_PADDOCK_GROUP_VALUE_LABEL?: string;
    PREMIUM_RACE_PADDOCK_LABEL_COMMENT?: string;
    PREMIUM_RACE_PADDOCK_LABEL_EVALUATION?: string;
    PREMIUM_RACE_PADDOCK_LABEL_FRAME?: string;
    PREMIUM_RACE_PADDOCK_LABEL_HORSE_NAME?: string;
    PREMIUM_RACE_PADDOCK_LABEL_HORSE_NUMBER?: string;
    PREMIUM_RACE_PADDOCK_PENDING_TEXT?: string;
    PREMIUM_RACE_PADDOCK_ROW_CLASS?: string;
    PREMIUM_RACE_PADDOCK_TABLE_CLASS?: string;
    PREMIUM_RACE_PADDOCK_UNAVAILABLE_TEXT?: string;
  },
): PremiumPaddockParseResult => {
  const activeHtml = stripHtmlComments(html);
  const pageText = cleanText(activeHtml);
  const unavailableText = env.PREMIUM_RACE_PADDOCK_UNAVAILABLE_TEXT;
  const pendingText = env.PREMIUM_RACE_PADDOCK_PENDING_TEXT;
  const unavailable = unavailableText ? pageText.includes(unavailableText) : false;
  const authRequired =
    /Premium_Regist_Box|Premium_Regist_Box02|Premium_Regist_Btn/u.test(activeHtml) ||
    /登録して続きを見る|登録済みの方はこちらからログイン|すでに登録済みの方はここからログイン|ログイン/u.test(
      pageText,
    );
  const pending =
    (pendingText ? pageText.includes(pendingText) : false) ||
    authRequired ||
    /PaddockDummy|SampleDummy/u.test(activeHtml);
  const configuredTableSections = extractTablesByClass(
    activeHtml,
    env.PREMIUM_RACE_PADDOCK_TABLE_CLASS,
  );
  const defaultTableSections =
    env.PREMIUM_RACE_PADDOCK_TABLE_CLASS === DEFAULT_PADDOCK_TABLE_CLASS
      ? []
      : extractTablesByClass(activeHtml, DEFAULT_PADDOCK_TABLE_CLASS);
  const tableSections =
    configuredTableSections.length > 0 ? configuredTableSections : defaultTableSections;
  const rowGroups =
    tableSections.length > 0
      ? tableSections.flatMap((table) => {
          if (/PaddockDummy|SampleDummy/u.test(table.fullHtml)) {
            return [];
          }
          const heading = cleanText(table.before);
          const groupKey: "favorite" | "value" =
            env.PREMIUM_RACE_PADDOCK_GROUP_VALUE_LABEL &&
            heading.includes(env.PREMIUM_RACE_PADDOCK_GROUP_VALUE_LABEL)
              ? "value"
              : "favorite";
          return extractRowsByClass(table.html, "*").map((row) => ({ groupKey, row }));
        })
      : extractRowsByClass(activeHtml, env.PREMIUM_RACE_PADDOCK_ROW_CLASS).map(
          (row, index, rows) => ({
            groupKey: (index < Math.ceil(rows.length / 2) ? "favorite" : "value") as
              | "favorite"
              | "value",
            row,
          }),
        );
  const bulletins = rowGroups
    .map(({ groupKey, row }): PremiumPaddockBulletin | null => {
      const horseNumber = normalizeHorseNumber(
        extractClassCell(row, env.PREMIUM_RACE_PADDOCK_LABEL_HORSE_NUMBER),
      );
      if (horseNumber) {
        return {
          commentText:
            cleanText(extractClassCell(row, env.PREMIUM_RACE_PADDOCK_LABEL_COMMENT)) || null,
          evaluationText:
            cleanText(extractClassCell(row, env.PREMIUM_RACE_PADDOCK_LABEL_EVALUATION)) || null,
          frameNumber: normalizeHorseNumber(
            extractClassCell(row, env.PREMIUM_RACE_PADDOCK_LABEL_FRAME),
          ),
          groupKey,
          horseName:
            cleanText(extractClassCell(row, env.PREMIUM_RACE_PADDOCK_LABEL_HORSE_NAME)) || null,
          horseNumber,
        };
      }
      return parsePremiumPaddockRowFromCells(row, groupKey);
    })
    .filter((row): row is PremiumPaddockBulletin => row !== null);
  return {
    authRequired: bulletins.length === 0 && authRequired,
    bulletins,
    pending: bulletins.length === 0 && pending,
    unavailable: bulletins.length === 0 && unavailable && !pending,
  };
};
