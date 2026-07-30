/**
 * Usage Redesign — Data Store
 *
 * All query functions and aggregation jobs for the new Usage section.
 * Tables: member_weekly_visits, member_tier_transitions, week_annotations
 */

import { getPool } from "./database";
import { ACTIVE_STATES_SQL } from "../analytics/metrics/filters";

// ── Tier Assignment ─────────────────────────────────────────

export type Segment = "members" | "sky3" | "tv";

const PLAN_CATEGORY_TO_SEGMENT: Record<string, Segment> = {
  MEMBER: "members",
  SKY3: "sky3",
  SKY_TING_TV: "tv",
};

const SEGMENT_TO_PLAN_CATEGORY: Record<Segment, string> = {
  members: "MEMBER",
  sky3: "SKY3",
  tv: "SKY_TING_TV",
};

export function assignTier(segment: Segment, visitCount: number): string {
  if (segment === "members") {
    if (visitCount === 0) return "dormant";
    if (visitCount <= 2) return "low";
    if (visitCount <= 4) return "target";
    if (visitCount <= 8) return "strong";
    return "power_user";
  }
  if (segment === "sky3") {
    if (visitCount === 0) return "not_using";
    if (visitCount === 1) return "barely_using";
    if (visitCount === 2) return "getting_there";
    if (visitCount === 3) return "full_use";
    return "wants_more";
  }
  // tv — based on TV registrations in the member's last completed billing cycle
  // (~28-31 days for monthly subs; last 28 days before renewal for annuals).
  // Calibrated from live data: 48% inactive / 24% light / ~18% active / ~10% engaged.
  if (visitCount === 0) return "inactive";
  if (visitCount <= 2) return "light";
  if (visitCount <= 7) return "active";
  return "engaged";
}

export const MEMBERS_TIER_ORDER = ["dormant", "low", "target", "strong", "power_user"];
export const SKY3_TIER_ORDER = ["not_using", "barely_using", "getting_there", "full_use", "wants_more"];
export const TV_TIER_ORDER = ["inactive", "light", "active", "engaged"];

function getTierOrder(segment: Segment): string[] {
  if (segment === "members") return MEMBERS_TIER_ORDER;
  if (segment === "sky3") return SKY3_TIER_ORDER;
  return TV_TIER_ORDER;
}

function computeDirection(segment: Segment, priorTier: string, currentTier: string): "up" | "down" | "same" {
  const order = getTierOrder(segment);
  const priorIdx = order.indexOf(priorTier);
  const currentIdx = order.indexOf(currentTier);
  if (currentIdx > priorIdx) return "up";
  if (currentIdx < priorIdx) return "down";
  return "same";
}

/** Tiers considered "at target" for % Hitting Target calculations */
const TARGET_TIERS: Record<Segment, string[]> = {
  members: ["target", "strong", "power_user"],
  sky3: ["full_use", "wants_more"],
  tv: ["light", "active", "engaged"],
};

export const TIER_DISPLAY_LABELS: Record<string, string> = {
  dormant: "Dormant",
  low: "Low",
  target: "Target",
  strong: "Strong",
  power_user: "Power User",
  // Sky3 (new bands)
  not_using: "Not Using",
  barely_using: "Barely Using",
  getting_there: "Getting There",
  full_use: "Using All 3 Classes",
  wants_more: "Wants More",
  // Legacy Sky3 keys (for transition compatibility)
  unused_pack: "Not Using",
  save_candidate: "Barely Using",
  building_habit: "Getting There",
  upgrade_candidate: "Using All 3 Classes",
  ready_to_upgrade: "Wants More",
  // TV
  inactive: "Inactive",
  light: "Light",
  active: "Active",
  engaged: "Engaged",
};

export const TIER_COLORS: Record<string, string> = {
  dormant: "#C0392B",
  low: "#E67E22",
  target: "#27AE60",
  strong: "#2ECC71",
  power_user: "#1ABC9C",
  // Sky3 (new warm-to-green gradient)
  not_using: "#E8D5D0",
  barely_using: "#F0DCC8",
  getting_there: "#F5EAB8",
  full_use: "#C8E6C9",
  wants_more: "#A5D6A7",
  // Legacy Sky3 keys
  unused_pack: "#E8D5D0",
  save_candidate: "#F0DCC8",
  building_habit: "#F5EAB8",
  upgrade_candidate: "#C8E6C9",
  ready_to_upgrade: "#A5D6A7",
  // TV
  inactive: "#C0392B",
  light: "#E67E22",
  active: "#27AE60",
  engaged: "#1ABC9C",
};

export const DIRECTION_LABELS: Record<string, string> = {
  up: "↑",
  down: "↓",
  same: "→",
};

export const DELTA_COLORS = {
  positive: "#27AE60",
  negative: "#C0392B",
  neutral: "#95A5A6",
};

export const REVENUE_OPPORTUNITY_COPY: Record<string, { means: string; action: string }> = {
  unused_pack: { means: "Will probably cancel", action: "Win-back sequence" },
  save_candidate: { means: "At risk of canceling", action: "Engagement check-in" },
  building_habit: { means: "Getting value, could go either way", action: "Nurture" },
  upgrade_candidate: { means: "Maxed out — want more", action: "Offer membership" },
  ready_to_upgrade: { means: "Already buying extra", action: "Priority upgrade outreach" },
};

// ── Helpers ─────────────────────────────────────────────────

/** Get Monday of the ISO week containing the given date */
function getWeekStart(date: Date): string {
  const d = new Date(date);
  const day = d.getUTCDay(); // 0=Sun, 1=Mon, ...
  const diff = day === 0 ? -6 : 1 - day; // shift to Monday
  d.setUTCDate(d.getUTCDate() + diff);
  return d.toISOString().slice(0, 10);
}

/** Get the Monday N weeks ago from now */
function weeksAgo(n: number): string {
  const d = new Date();
  d.setUTCDate(d.getUTCDate() - n * 7);
  return getWeekStart(d);
}

/** Get the current week's Monday */
function currentWeekStart(): string {
  return getWeekStart(new Date());
}

// ── Aggregation Jobs ────────────────────────────────────────

/**
 * Compute weekly visit snapshots for a given week.
 * For Members/Sky3: count registrations in that ISO week.
 * For TV: count registrations in trailing 14 days from week_start.
 */
export async function computeWeeklyVisits(weekStart: string): Promise<number> {
  const pool = getPool();

  // Get active subscribers per segment
  // Members and Sky3: count visits in the ISO week (Mon-Sun)
  const inStudioResult = await pool.query(`
    WITH active_subs AS (
      SELECT DISTINCT ON (LOWER(a.customer_email), a.plan_category)
        LOWER(a.customer_email) AS email,
        a.customer_name AS name,
        a.plan_category
      FROM auto_renews a
      WHERE a.plan_state IN (${ACTIVE_STATES_SQL})
        AND a.plan_category IN ('MEMBER', 'SKY3')
        AND a.customer_email IS NOT NULL
        AND (a.canceled_at IS NULL OR a.canceled_at::date > CURRENT_DATE)
        AND NOT (
          a.plan_category = 'SKY3'
          AND EXISTS (
            SELECT 1 FROM auto_renews m
            WHERE LOWER(m.customer_email) = LOWER(a.customer_email)
              AND m.plan_category = 'MEMBER'
              AND m.plan_state IN (${ACTIVE_STATES_SQL})
          )
        )
    ),
    visit_counts AS (
      SELECT
        LOWER(r.email) AS email,
        COUNT(*) FILTER (WHERE r.pass IS NULL OR r.pass NOT ILIKE '%TV%') AS visit_count
      FROM registrations r
      WHERE r.attended_at >= $1::date
        AND r.attended_at < ($1::date + INTERVAL '7 days')
        AND r.state IN ('redeemed', 'confirmed')
        AND r.email IS NOT NULL
      GROUP BY LOWER(r.email)
    )
    INSERT INTO member_weekly_visits (member_email, segment, week_start, visit_count, tier)
    SELECT
      s.email,
      CASE s.plan_category
        WHEN 'MEMBER' THEN 'members'
        WHEN 'SKY3' THEN 'sky3'
      END AS segment,
      $1::date AS week_start,
      COALESCE(v.visit_count, 0) AS visit_count,
      '' AS tier
    FROM active_subs s
    LEFT JOIN visit_counts v ON v.email = s.email
    ON CONFLICT (member_email, segment, week_start) DO UPDATE
      SET visit_count = EXCLUDED.visit_count
    RETURNING id
  `, [weekStart]);

  // TV: count registrations in trailing 14 days
  const tvResult = await pool.query(`
    WITH active_tv_subs AS (
      SELECT DISTINCT ON (LOWER(customer_email))
        LOWER(customer_email) AS email,
        customer_name AS name
      FROM auto_renews
      WHERE plan_state IN (${ACTIVE_STATES_SQL})
        AND (current_state IS NULL OR current_state = 'active')
        AND plan_category = 'SKY_TING_TV'
        AND customer_email IS NOT NULL
    ),
    session_counts AS (
      SELECT
        LOWER(r.email) AS email,
        COUNT(*) AS visit_count
      FROM registrations r
      WHERE r.attended_at >= ($1::date - INTERVAL '14 days')
        AND r.attended_at < $1::date
        AND r.state IN ('redeemed', 'confirmed')
        AND r.email IS NOT NULL
      GROUP BY LOWER(r.email)
    )
    INSERT INTO member_weekly_visits (member_email, segment, week_start, visit_count, tier)
    SELECT
      s.email,
      'tv' AS segment,
      $1::date AS week_start,
      COALESCE(sc.visit_count, 0) AS visit_count,
      '' AS tier
    FROM active_tv_subs s
    LEFT JOIN session_counts sc ON sc.email = s.email
    ON CONFLICT (member_email, segment, week_start) DO UPDATE
      SET visit_count = EXCLUDED.visit_count
    RETURNING id
  `, [weekStart]);

  const totalRows = (inStudioResult.rowCount ?? 0) + (tvResult.rowCount ?? 0);

  // For TV: assign tier directly (14-day trailing window = directly meaningful)
  // For Members/Sky3: store empty tier — real tiers computed from multi-week aggregates
  // in query functions and computeTierTransitions
  await pool.query(`
    UPDATE member_weekly_visits SET tier = CASE
      WHEN segment = 'tv' THEN CASE
        WHEN visit_count = 0 THEN 'inactive'
        WHEN visit_count = 1 THEN 'light'
        WHEN visit_count <= 3 THEN 'active'
        ELSE 'engaged' END
      ELSE ''
    END
    WHERE week_start = $1
  `, [weekStart]);

  return totalRows;
}

/**
 * Compute tier transitions between two periods.
 * periodWeeks = how many weeks per period (default 4).
 * currentPeriodStart = Monday of the current period's first week.
 */
export async function computeTierTransitions(currentPeriodStart: string, periodWeeks = 4): Promise<number> {
  const pool = getPool();

  // Aggregate visits per member over the period
  // Current period: currentPeriodStart to currentPeriodStart + periodWeeks weeks
  // Prior period: currentPeriodStart - periodWeeks weeks to currentPeriodStart
  const priorStart = new Date(currentPeriodStart);
  priorStart.setUTCDate(priorStart.getUTCDate() - periodWeeks * 7);
  const priorStartStr = priorStart.toISOString().slice(0, 10);
  const periodEnd = new Date(currentPeriodStart);
  periodEnd.setUTCDate(periodEnd.getUTCDate() + periodWeeks * 7);
  const periodEndStr = periodEnd.toISOString().slice(0, 10);

  // Get aggregated visit counts per member for current and prior periods
  const result = await pool.query(`
    WITH current_period AS (
      SELECT member_email, segment,
        SUM(visit_count) AS total_visits,
        MAX(tier) AS tier_placeholder
      FROM member_weekly_visits
      WHERE week_start >= $1::date AND week_start < $2::date
      GROUP BY member_email, segment
    ),
    prior_period AS (
      SELECT member_email, segment,
        SUM(visit_count) AS total_visits
      FROM member_weekly_visits
      WHERE week_start >= $3::date AND week_start < $1::date
      GROUP BY member_email, segment
    ),
    member_names AS (
      SELECT DISTINCT ON (LOWER(customer_email))
        LOWER(customer_email) AS email,
        customer_name AS name
      FROM auto_renews
      WHERE customer_email IS NOT NULL
      ORDER BY LOWER(customer_email), id DESC
    )
    INSERT INTO member_tier_transitions
      (member_email, member_name, segment, period_start, period_end,
       prior_tier, current_tier, direction, prior_visits, current_visits, subscribed_both)
    SELECT
      c.member_email,
      mn.name,
      c.segment,
      $1::date AS period_start,
      $2::date AS period_end,
      '' AS prior_tier,
      '' AS current_tier,
      '' AS direction,
      COALESCE(p.total_visits, 0) AS prior_visits,
      c.total_visits AS current_visits,
      (p.member_email IS NOT NULL) AS subscribed_both
    FROM current_period c
    LEFT JOIN prior_period p ON p.member_email = c.member_email AND p.segment = c.segment
    LEFT JOIN member_names mn ON mn.email = c.member_email
    ON CONFLICT (member_email, segment, period_start) DO UPDATE
      SET prior_visits = EXCLUDED.prior_visits,
          current_visits = EXCLUDED.current_visits,
          subscribed_both = EXCLUDED.subscribed_both,
          member_name = EXCLUDED.member_name
    RETURNING id, member_email, segment, prior_visits, current_visits, subscribed_both
  `, [currentPeriodStart, periodEndStr, priorStartStr]);

  // Bulk-update tiers and direction using SQL
  // months_in_period ≈ periodWeeks / 4.33
  const monthsInPeriod = periodWeeks / 4.33;

  // Helper: builds a tier CASE expression for a given visit expression
  const tierCase = (visitExpr: string, seg: string) => {
    if (seg === "members") {
      return `CASE
        WHEN ${visitExpr} = 0 THEN 'dormant'
        WHEN ${visitExpr} <= 2 THEN 'low'
        WHEN ${visitExpr} <= 4 THEN 'target'
        WHEN ${visitExpr} <= 8 THEN 'strong'
        ELSE 'power_user' END`;
    }
    if (seg === "sky3") {
      return `CASE
        WHEN ${visitExpr} = 0 THEN 'not_using'
        WHEN ${visitExpr} = 1 THEN 'barely_using'
        WHEN ${visitExpr} = 2 THEN 'getting_there'
        WHEN ${visitExpr} = 3 THEN 'full_use'
        ELSE 'wants_more' END`;
    }
    // tv
    return `CASE
      WHEN ${visitExpr} = 0 THEN 'inactive'
      WHEN ${visitExpr} = 1 THEN 'light'
      WHEN ${visitExpr} <= 3 THEN 'active'
      ELSE 'engaged' END`;
  };

  for (const seg of ["members", "sky3", "tv"] as Segment[]) {
    // For Members/Sky3: visits per month = ROUND(total_visits / monthsInPeriod)
    // For TV: average per week = ROUND(total_visits / periodWeeks)
    const currentVisitExpr = seg === "tv"
      ? `ROUND(current_visits::numeric / ${periodWeeks})`
      : `ROUND(current_visits::numeric / ${monthsInPeriod})`;
    const priorVisitExpr = seg === "tv"
      ? `ROUND(prior_visits::numeric / ${periodWeeks})`
      : `CASE WHEN subscribed_both THEN ROUND(prior_visits::numeric / ${monthsInPeriod}) ELSE 0 END`;

    const currentTierExpr = tierCase(currentVisitExpr, seg);
    const priorTierExpr = `CASE WHEN subscribed_both THEN ${tierCase(priorVisitExpr, seg)} ELSE ${currentTierExpr} END`;

    // Build tier order for direction comparison
    const tierOrder = getTierOrder(seg);
    const tierOrderCase = tierOrder.map((t, i) => `WHEN '${t}' THEN ${i}`).join(" ");
    const currentIdxExpr = `(CASE ${currentTierExpr} ${tierOrderCase} ELSE 0 END)`;
    const priorIdxExpr = `(CASE ${priorTierExpr} ${tierOrderCase} ELSE 0 END)`;

    await pool.query(`
      UPDATE member_tier_transitions SET
        current_tier = ${currentTierExpr},
        prior_tier = ${priorTierExpr},
        direction = CASE
          WHEN NOT subscribed_both THEN 'same'
          WHEN ${currentIdxExpr} > ${priorIdxExpr} THEN 'up'
          WHEN ${currentIdxExpr} < ${priorIdxExpr} THEN 'down'
          ELSE 'same'
        END
      WHERE segment = $1 AND period_start = $2::date
    `, [seg, currentPeriodStart]);
  }

  return result.rowCount ?? 0;
}

/**
 * Backfill usage data for the last N weeks.
 */
export async function backfillUsageData(weeks = 12): Promise<void> {
  console.log(`[usage] Backfilling ${weeks} weeks of usage data...`);

  // Compute weekly visits for each week
  for (let i = weeks; i >= 0; i--) {
    const ws = weeksAgo(i);
    const count = await computeWeeklyVisits(ws);
    console.log(`[usage] Week ${ws}: ${count} rows`);
  }

  // Compute transitions for each possible period start
  // With 4-week periods, we need at least 8 weeks of data for one transition
  for (let i = weeks - 4; i >= 0; i -= 4) {
    const ps = weeksAgo(i);
    const count = await computeTierTransitions(ps, 4);
    console.log(`[usage] Transitions from ${ps}: ${count} rows`);
  }

  console.log("[usage] Backfill complete");
}

// ── Period-Aggregated Tier Helper ────────────────────────────

/**
 * SQL CTE fragment that aggregates weekly visit data over a period
 * and assigns tiers based on the summed monthly-equivalent visit count.
 *
 * Returns rows: (member_email, segment, total_visits, tier)
 *
 * For Members/Sky3: sums visit_count over all weeks in [periodStart, periodEnd),
 *   then divides by months to get monthly rate, assigns tier.
 * For TV: uses the latest week's tier directly (14-day trailing = already meaningful).
 */
async function getPeriodTiers(
  pool: import("pg").Pool,
  segments: Segment[],
  periodStart: string,
  periodWeeks: number
): Promise<{ member_email: string; segment: string; total_visits: number; tier: string }[]> {
  const segList = segments.map(s => `'${s}'`).join(",");
  const periodEnd = new Date(periodStart);
  periodEnd.setUTCDate(periodEnd.getUTCDate() + periodWeeks * 7);
  const endStr = periodEnd.toISOString().slice(0, 10);
  const monthsInPeriod = periodWeeks / 4.33;

  const { rows } = await pool.query(`
    WITH agg AS (
      SELECT member_email, segment, SUM(visit_count) AS total_visits
      FROM member_weekly_visits
      WHERE segment IN (${segList})
        AND week_start >= $1::date AND week_start < $2::date
      GROUP BY member_email, segment
    )
    SELECT member_email, segment, total_visits,
      CASE
        WHEN segment IN ('members') THEN CASE
          WHEN total_visits = 0 THEN 'dormant'
          WHEN ROUND(total_visits / ${monthsInPeriod}) <= 2 THEN 'low'
          WHEN ROUND(total_visits / ${monthsInPeriod}) <= 4 THEN 'target'
          WHEN ROUND(total_visits / ${monthsInPeriod}) <= 8 THEN 'strong'
          ELSE 'power_user' END
        WHEN segment = 'sky3' THEN CASE
          WHEN total_visits = 0 THEN 'not_using'
          WHEN ROUND(total_visits / ${monthsInPeriod}) <= 1 THEN 'barely_using'
          WHEN ROUND(total_visits / ${monthsInPeriod}) <= 2 THEN 'getting_there'
          WHEN ROUND(total_visits / ${monthsInPeriod}) <= 3 THEN 'full_use'
          ELSE 'wants_more' END
        WHEN segment = 'tv' THEN CASE
          WHEN total_visits = 0 THEN 'inactive'
          WHEN total_visits = 1 THEN 'light'
          WHEN total_visits <= 3 THEN 'active'
          ELSE 'engaged' END
        ELSE ''
      END AS tier
    FROM agg
  `, [periodStart, endStr]);

  return rows as { member_email: string; segment: string; total_visits: number; tier: string }[];
}

/**
 * Convenience: get tier counts for given segments in a period.
 * Returns { total, atTarget } for % Hitting Target calculations.
 */
async function getPeriodTierCounts(
  pool: import("pg").Pool,
  segments: Segment[],
  periodStart: string,
  periodWeeks: number
): Promise<{ total: number; atTarget: number; tierCounts: Record<string, number> }> {
  const rows = await getPeriodTiers(pool, segments, periodStart, periodWeeks);
  const tierCounts: Record<string, number> = {};
  let atTarget = 0;
  for (const r of rows) {
    tierCounts[r.tier] = (tierCounts[r.tier] || 0) + 1;
    const seg = r.segment as Segment;
    if (TARGET_TIERS[seg]?.includes(r.tier)) atTarget++;
  }
  return { total: rows.length, atTarget, tierCounts };
}

// ── Query Functions (used by API endpoints) ─────────────────

export interface ScorecardCard {
  key: string;
  label: string;
  value: number;
  format: "pct" | "count" | "signed_count" | "decimal";
  sparkline: number[];
  delta: number;
  deltaType: "pct" | "count";
  invertDirection: boolean; // true for dormant (lower is better)
}

/**
 * Get scorecard metrics for the Overview or a specific segment.
 */
export async function getUsageScorecard(
  periodWeeks = 4,
  segment: Segment | "all" = "all"
): Promise<ScorecardCard[]> {
  const pool = getPool();
  const now = currentWeekStart();

  // Determine the periods
  const periodStart = weeksAgo(periodWeeks);
  const priorPeriodStart = weeksAgo(periodWeeks * 2);

  // Helper to get % hitting target for a set of segments in a period
  async function pctHittingTarget(segs: Segment[], start: string, weeks: number): Promise<number> {
    const { total, atTarget } = await getPeriodTierCounts(pool, segs, start, weeks);
    if (total === 0) return 0;
    return Math.round((atTarget / total) * 1000) / 10;
  }

  // Helper to get net movement for a period
  async function getNetMovement(segs: Segment[], start: string): Promise<{ up: number; stayed: number; down: number; net: number }> {
    const segList = segs.map(s => `'${s}'`).join(",");
    const { rows } = await pool.query(`
      SELECT
        COUNT(*) FILTER (WHERE direction = 'up') AS moved_up,
        COUNT(*) FILTER (WHERE direction = 'same') AS stayed,
        COUNT(*) FILTER (WHERE direction = 'down') AS slipped_down
      FROM member_tier_transitions
      WHERE segment IN (${segList})
        AND period_start = $1::date
        AND subscribed_both = true
    `, [start]);
    const r = rows[0] || { moved_up: 0, stayed: 0, slipped_down: 0 };
    const up = Number(r.moved_up);
    const down = Number(r.slipped_down);
    return { up, stayed: Number(r.stayed), down, net: up - down };
  }

  // Helper to get dormant/inactive count (uses period-aggregated tiers)
  async function getDormantCount(segs: Segment[], pStart: string, pWeeks: number): Promise<number> {
    const dormantTiers = new Set(["dormant", "inactive", "unused_pack"]);
    const { tierCounts } = await getPeriodTierCounts(pool, segs, pStart, pWeeks);
    let count = 0;
    for (const [tier, cnt] of Object.entries(tierCounts)) {
      if (dormantTiers.has(tier)) count += cnt;
    }
    return count;
  }

  // Helper for total subscribed
  async function getTotalSubscribed(segs: Segment[]): Promise<number> {
    const cats = segs.map(s => `'${SEGMENT_TO_PLAN_CATEGORY[s]}'`).join(",");
    const { rows } = await pool.query(`
      SELECT COUNT(DISTINCT LOWER(customer_email)) AS cnt
      FROM auto_renews
      WHERE plan_state IN (${ACTIVE_STATES_SQL})
        AND (current_state IS NULL OR current_state = 'active')
        AND plan_category IN (${cats})
        AND customer_email IS NOT NULL
    `);
    return Number(rows[0]?.cnt ?? 0);
  }

  // Determine segments to query
  const targetSegs: Segment[] = segment === "all"
    ? ["members", "sky3", "tv"]
    : [segment];
  const inStudioSegs: Segment[] = segment === "all"
    ? ["members", "sky3"]
    : segment === "tv" ? [] : [segment];
  const tvSegs: Segment[] = segment === "all" || segment === "tv"
    ? ["tv"]
    : [];

  // Sparkline helper: get 8 weekly values for a metric
  async function getSparkline(fn: (ws: string) => Promise<number>): Promise<number[]> {
    const points: number[] = [];
    for (let i = 7; i >= 0; i--) {
      const ws = weeksAgo(i);
      points.push(await fn(ws));
    }
    return points;
  }

  const cards: ScorecardCard[] = [];

  // Card 1: % Hitting Target (Members + Sky3, or segment-specific)
  if (inStudioSegs.length > 0) {
    const current = await pctHittingTarget(inStudioSegs, periodStart, periodWeeks);
    const prior = await pctHittingTarget(inStudioSegs, priorPeriodStart, periodWeeks);
    const sparkline = await getSparkline(async (ws) => {
      return pctHittingTarget(inStudioSegs, ws, periodWeeks);
    });
    cards.push({
      key: "pct_hitting_target",
      label: "% Hitting Target",
      value: current,
      format: "pct",
      sparkline,
      delta: Math.round((current - prior) * 10) / 10,
      deltaType: "pct",
      invertDirection: false,
    });
  }

  // Card 2: % Active 14-Day (TV) — only if we have TV in scope
  if (tvSegs.length > 0) {
    const tvActive = async (ws: string): Promise<number> => {
      const { rows } = await pool.query(`
        SELECT tier FROM member_weekly_visits
        WHERE segment = 'tv' AND week_start = $1::date
      `, [ws]);
      if (rows.length === 0) return 0;
      const active = rows.filter((r: { tier: string }) =>
        TARGET_TIERS.tv.includes(r.tier)
      ).length;
      return Math.round((active / rows.length) * 1000) / 10;
    };
    // Find the latest week with TV data
    const { rows: latestRows } = await pool.query(`
      SELECT MAX(week_start) AS ws FROM member_weekly_visits WHERE segment = 'tv'
    `);
    const latestWs = latestRows[0]?.ws;
    const current = latestWs ? await tvActive(latestWs) : 0;
    // Prior: 4 weeks before latest
    const priorWs = latestWs ? (() => {
      const d = new Date(latestWs);
      d.setUTCDate(d.getUTCDate() - periodWeeks * 7);
      return d.toISOString().slice(0, 10);
    })() : null;
    const prior = priorWs ? await tvActive(priorWs) : 0;
    const sparkline = await getSparkline(tvActive);
    cards.push({
      key: "pct_active_tv",
      label: "% Active 14-Day (TV)",
      value: current,
      format: "pct",
      sparkline,
      delta: Math.round((current - prior) * 10) / 10,
      deltaType: "pct",
      invertDirection: false,
    });
  }

  // Card 3: Net Movement
  {
    // Find the latest transition period
    const { rows: periodRows } = await pool.query(`
      SELECT DISTINCT period_start FROM member_tier_transitions
      WHERE segment IN (${targetSegs.map(s => `'${s}'`).join(",")})
      ORDER BY period_start DESC LIMIT 2
    `);
    const currentPeriod = periodRows[0]?.period_start;
    const priorPeriod = periodRows[1]?.period_start;

    const currentMov = currentPeriod ? await getNetMovement(targetSegs, currentPeriod) : { up: 0, stayed: 0, down: 0, net: 0 };
    const priorMov = priorPeriod ? await getNetMovement(targetSegs, priorPeriod) : { up: 0, stayed: 0, down: 0, net: 0 };

    // Sparkline: net movement per available period
    const sparkline: number[] = [];
    const { rows: allPeriods } = await pool.query(`
      SELECT DISTINCT period_start FROM member_tier_transitions
      WHERE segment IN (${targetSegs.map(s => `'${s}'`).join(",")})
      ORDER BY period_start DESC LIMIT 8
    `);
    for (const p of allPeriods.reverse()) {
      const m = await getNetMovement(targetSegs, p.period_start);
      sparkline.push(m.net);
    }

    cards.push({
      key: "net_movement",
      label: "Net Movement",
      value: currentMov.net,
      format: "signed_count",
      sparkline,
      delta: currentMov.net - priorMov.net,
      deltaType: "count",
      invertDirection: false,
    });
  }

  // Card 4: Dormant / Inactive Count
  {
    const current = await getDormantCount(targetSegs, periodStart, periodWeeks);
    const prior = await getDormantCount(targetSegs, priorPeriodStart, periodWeeks);

    const sparkline = await getSparkline(async (ws) => {
      return getDormantCount(targetSegs, ws, periodWeeks);
    });

    cards.push({
      key: "dormant_count",
      label: "Dormant / Inactive",
      value: current,
      format: "count",
      sparkline,
      delta: current - prior,
      deltaType: "count",
      invertDirection: true, // fewer is better
    });
  }

  // Card 5: Total Subscribed
  {
    const current = await getTotalSubscribed(targetSegs);
    // Prior subscribed count isn't directly available without historical snapshots
    // Use the count of members in the prior week's member_weekly_visits as a proxy
    const priorWs = weeksAgo(periodWeeks);
    const segList = targetSegs.map(s => `'${s}'`).join(",");
    const { rows: priorRows } = await pool.query(`
      SELECT COUNT(*) AS cnt FROM member_weekly_visits
      WHERE segment IN (${segList}) AND week_start = $1::date
    `, [priorWs]);
    const prior = Number(priorRows[0]?.cnt ?? 0);

    const sparkline = await getSparkline(async (ws) => {
      const { rows } = await pool.query(`
        SELECT COUNT(*) AS cnt FROM member_weekly_visits
        WHERE segment IN (${segList}) AND week_start = $1::date
      `, [ws]);
      return Number(rows[0]?.cnt ?? 0);
    });

    cards.push({
      key: "total_subscribed",
      label: "Total Subscribed",
      value: current,
      format: "count",
      sparkline,
      delta: current - prior,
      deltaType: "count",
      invertDirection: false,
    });
  }

  // For Sky3: replace default cards with Sky3-specific ones
  if (segment === "sky3") {
    const sky3Cards: ScorecardCard[] = [];
    const { stableEmails: sky3StableEmails } = await getStableSky3Cohort(pool, periodStart, periodWeeks);
    const sky3CycleRows = await getSky3CycleTiers(pool, sky3StableEmails);
    const buildCountsFromCycle = (rows: Sky3CycleTierRow[], pickPrior: boolean) => {
      const eligible = pickPrior ? rows.filter(r => r.prior_tier !== null) : rows;
      const counts: Record<string, number> = {};
      for (const r of eligible) {
        const tier = pickPrior ? (r.prior_tier as string) : r.tier;
        counts[tier] = (counts[tier] || 0) + 1;
      }
      const atTarget = eligible.filter(r => {
        const tier = pickPrior ? (r.prior_tier as string) : r.tier;
        return TARGET_TIERS.sky3?.includes(tier);
      }).length;
      return { total: eligible.length, atTarget, tierCounts: counts };
    };
    const currentTiers = buildCountsFromCycle(sky3CycleRows, false);
    const priorTiers = buildCountsFromCycle(sky3CycleRows, true);

    // Card 1: % Using 3+ Classes (full_use + wants_more)
    const fullUseTiers = ["full_use", "wants_more"];
    const curFullUse = fullUseTiers.reduce((s, t) => s + (currentTiers.tierCounts[t] || 0), 0);
    const curFullUsePct = currentTiers.total > 0 ? Math.round((curFullUse / currentTiers.total) * 1000) / 10 : 0;
    const priFullUse = fullUseTiers.reduce((s, t) => s + (priorTiers.tierCounts[t] || 0), 0);
    const priFullUsePct = priorTiers.total > 0 ? Math.round((priFullUse / priorTiers.total) * 1000) / 10 : 0;
    sky3Cards.push({
      key: "pct_full_use", label: "% Using 3+ Classes", value: curFullUsePct, format: "pct",
      sparkline: [], delta: Math.round((curFullUsePct - priFullUsePct) * 10) / 10, deltaType: "pct", invertDirection: false,
    });

    // Card 2: % Not Using (0-1 visits) — inverted (lower is better)
    const notUsingTiers = ["not_using", "barely_using"];
    const curNotUsing = notUsingTiers.reduce((s, t) => s + (currentTiers.tierCounts[t] || 0), 0);
    const curNotUsingPct = currentTiers.total > 0 ? Math.round((curNotUsing / currentTiers.total) * 1000) / 10 : 0;
    const priNotUsing = notUsingTiers.reduce((s, t) => s + (priorTiers.tierCounts[t] || 0), 0);
    const priNotUsingPct = priorTiers.total > 0 ? Math.round((priNotUsing / priorTiers.total) * 1000) / 10 : 0;
    sky3Cards.push({
      key: "pct_not_using", label: "% Not Using (0\u20131)", value: curNotUsingPct, format: "pct",
      sparkline: [], delta: Math.round((curNotUsingPct - priNotUsingPct) * 10) / 10, deltaType: "pct", invertDirection: true,
    });

    // Card 3: Wants More (4+ visits — real upgrade signal)
    const wantsMore = currentTiers.tierCounts["wants_more"] || 0;
    const priWantsMore = priorTiers.tierCounts["wants_more"] || 0;
    sky3Cards.push({
      key: "wants_more_count", label: "Wants More (4+)", value: wantsMore, format: "count",
      sparkline: [], delta: wantsMore - priWantsMore, deltaType: "count", invertDirection: false,
    });

    // Card 4: Total Subscribed
    const totalSub = cards.find(c => c.key === "total_subscribed");
    if (totalSub) sky3Cards.push(totalSub);

    return sky3Cards;
  }

  // For TV: replace default cards with TV-specific cycle-based ones
  if (segment === "tv") {
    const tvCards: ScorecardCard[] = [];
    const { stableEmails: tvStableEmails } = await getStableTvCohort(pool);
    const tvCycleRows = await getTvCycleTiers(pool, tvStableEmails);

    const buildCountsFromCycle = (rows: TvCycleTierRow[], pickPrior: boolean) => {
      const eligible = pickPrior ? rows.filter(r => r.prior_tier !== null) : rows;
      const counts: Record<string, number> = {};
      for (const r of eligible) {
        const tier = pickPrior ? (r.prior_tier as string) : r.tier;
        counts[tier] = (counts[tier] || 0) + 1;
      }
      const atTarget = eligible.filter(r => {
        const tier = pickPrior ? (r.prior_tier as string) : r.tier;
        return TARGET_TIERS.tv?.includes(tier);
      }).length;
      return { total: eligible.length, atTarget, tierCounts: counts };
    };
    const currentTiers = buildCountsFromCycle(tvCycleRows, false);
    const priorTiers = buildCountsFromCycle(tvCycleRows, true);

    // Card 1: % Active in Last Cycle (light + active + engaged)
    const curActivePct = currentTiers.total > 0
      ? Math.round((currentTiers.atTarget / currentTiers.total) * 1000) / 10 : 0;
    const priActivePct = priorTiers.total > 0
      ? Math.round((priorTiers.atTarget / priorTiers.total) * 1000) / 10 : 0;
    tvCards.push({
      key: "pct_active_tv", label: "% Active in Last Cycle", value: curActivePct, format: "pct",
      sparkline: [], delta: Math.round((curActivePct - priActivePct) * 10) / 10, deltaType: "pct", invertDirection: false,
    });

    // Card 2: % Inactive (0 visits in last cycle) — inverted
    const curInactive = currentTiers.tierCounts["inactive"] || 0;
    const curInactivePct = currentTiers.total > 0
      ? Math.round((curInactive / currentTiers.total) * 1000) / 10 : 0;
    const priInactive = priorTiers.tierCounts["inactive"] || 0;
    const priInactivePct = priorTiers.total > 0
      ? Math.round((priInactive / priorTiers.total) * 1000) / 10 : 0;
    tvCards.push({
      key: "pct_inactive_tv", label: "% Inactive (0 visits)", value: curInactivePct, format: "pct",
      sparkline: [], delta: Math.round((curInactivePct - priInactivePct) * 10) / 10, deltaType: "pct", invertDirection: true,
    });

    // Card 3: Engaged (8+ visits in last cycle — heaviest streamers)
    const engaged = currentTiers.tierCounts["engaged"] || 0;
    const priEngaged = priorTiers.tierCounts["engaged"] || 0;
    tvCards.push({
      key: "engaged_count_tv", label: "Engaged (8+)", value: engaged, format: "count",
      sparkline: [], delta: engaged - priEngaged, deltaType: "count", invertDirection: false,
    });

    // Card 4: Total Subscribed (reuse the calendar-based one from above)
    const totalSub = cards.find(c => c.key === "total_subscribed");
    if (totalSub) tvCards.push(totalSub);

    return tvCards;
  }

  // For segment-specific scorecards, add extra metrics
  if (segment === "members") {
    // Avg Visits/Mo — insert at position 3 (before Dormant)
    const segList = "'members'";
    const { rows } = await pool.query(`
      SELECT AVG(visit_count) AS avg_visits FROM member_weekly_visits
      WHERE segment = 'members'
        AND week_start = (SELECT MAX(week_start) FROM member_weekly_visits WHERE segment = 'members')
    `);
    const avgVisits = Math.round(Number(rows[0]?.avg_visits ?? 0) * 10) / 10;
    // Convert weekly avg to monthly (multiply by ~4.33)
    const monthlyAvg = Math.round(avgVisits * 4.33 * 10) / 10;

    const { rows: priorRows } = await pool.query(`
      SELECT AVG(visit_count) AS avg_visits FROM member_weekly_visits
      WHERE segment = 'members' AND week_start = $1::date
    `, [weeksAgo(periodWeeks)]);
    const priorAvg = Math.round(Number(priorRows[0]?.avg_visits ?? 0) * 4.33 * 10) / 10;

    cards.splice(3, 0, {
      key: "avg_visits_mo",
      label: "Avg Visits/Mo",
      value: monthlyAvg,
      format: "decimal",
      sparkline: [], // omit sparkline for simplicity
      delta: Math.round((monthlyAvg - priorAvg) * 10) / 10,
      deltaType: "count",
      invertDirection: false,
    });
  }

  return cards;
}

/**
 * Get trend line data: % hitting target per segment per week.
 */
export async function getUsageTrend(
  weeks = 12,
  segment: Segment | "all" = "all"
): Promise<{ segment: string; data: { week: string; value: number }[] }[]> {
  const pool = getPool();
  const startWeek = weeksAgo(weeks);

  const targetSegs: Segment[] = segment === "all"
    ? ["members", "sky3", "tv"]
    : [segment];

  const series: { segment: string; data: { week: string; value: number }[] }[] = [];

  for (const seg of targetSegs) {
    // For TV: weekly tier is already meaningful (14-day trailing)
    if (seg === "tv") {
      const { rows } = await pool.query(`
        SELECT week_start, tier
        FROM member_weekly_visits
        WHERE segment = 'tv' AND week_start >= $1::date
        ORDER BY week_start
      `, [startWeek]);

      const byWeek = new Map<string, { total: number; atTarget: number }>();
      for (const r of rows) {
        const ws = r.week_start as string;
        if (!byWeek.has(ws)) byWeek.set(ws, { total: 0, atTarget: 0 });
        const entry = byWeek.get(ws)!;
        entry.total++;
        if (TARGET_TIERS.tv.includes(r.tier)) entry.atTarget++;
      }

      const data = Array.from(byWeek.entries())
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([week, { total, atTarget }]) => ({
          week,
          value: total > 0 ? Math.round((atTarget / total) * 1000) / 10 : 0,
        }));
      series.push({ segment: seg, data });
    } else {
      // Members/Sky3: compute period-aggregated tier for each week as a rolling 4-week window
      const { rows: weekRows } = await pool.query(`
        SELECT DISTINCT week_start FROM member_weekly_visits
        WHERE segment = $1 AND week_start >= $2::date
        ORDER BY week_start
      `, [seg, startWeek]);

      const data: { week: string; value: number }[] = [];
      for (const wr of weekRows) {
        const ws = wr.week_start as string;
        // Use 4-week window ending at this week
        const windowStart = new Date(ws);
        windowStart.setUTCDate(windowStart.getUTCDate() - 3 * 7); // 4 weeks back
        const { total, atTarget } = await getPeriodTierCounts(pool, [seg], windowStart.toISOString().slice(0, 10), 4);
        data.push({
          week: ws,
          value: total > 0 ? Math.round((atTarget / total) * 1000) / 10 : 0,
        });
      }
      series.push({ segment: seg, data });
    }
  }

  return series;
}

/**
 * Get segment comparison table data.
 */
export async function getUsageSegments(periodWeeks = 4): Promise<{
  segment: string;
  subscribed: number;
  healthMetric: number;
  delta: number;
  netMovement: number;
}[]> {
  const pool = getPool();
  const segments: Segment[] = ["members", "sky3", "tv"];
  const results = [];

  for (const seg of segments) {
    const cat = SEGMENT_TO_PLAN_CATEGORY[seg];

    // Total subscribed
    const { rows: subRows } = await pool.query(`
      SELECT COUNT(DISTINCT LOWER(customer_email)) AS cnt
      FROM auto_renews
      WHERE plan_state IN (${ACTIVE_STATES_SQL})
        AND (current_state IS NULL OR current_state = 'active')
        AND plan_category = $1
        AND customer_email IS NOT NULL
    `, [cat]);
    const subscribed = Number(subRows[0]?.cnt ?? 0);

    // Health metric: use period-aggregated tiers
    const latestPeriodStart = weeksAgo(periodWeeks);
    const priorPeriodStartSeg = weeksAgo(periodWeeks * 2);

    let healthMetric = 0;
    let priorHealth = 0;

    {
      const { total, atTarget } = await getPeriodTierCounts(pool, [seg], latestPeriodStart, periodWeeks);
      if (total > 0) {
        healthMetric = Math.round((atTarget / total) * 1000) / 10;
      }

      const { total: priorTotal, atTarget: priorAt } = await getPeriodTierCounts(pool, [seg], priorPeriodStartSeg, periodWeeks);
      if (priorTotal > 0) {
        priorHealth = Math.round((priorAt / priorTotal) * 1000) / 10;
      }
    }

    // Net movement
    const { rows: periodRows } = await pool.query(`
      SELECT period_start FROM member_tier_transitions
      WHERE segment = $1
      ORDER BY period_start DESC LIMIT 1
    `, [seg]);
    let netMovement = 0;
    if (periodRows[0]) {
      const { rows: movRows } = await pool.query(`
        SELECT
          COUNT(*) FILTER (WHERE direction = 'up') AS up,
          COUNT(*) FILTER (WHERE direction = 'down') AS down
        FROM member_tier_transitions
        WHERE segment = $1 AND period_start = $2::date AND subscribed_both = true
      `, [seg, periodRows[0].period_start]);
      netMovement = Number(movRows[0]?.up ?? 0) - Number(movRows[0]?.down ?? 0);
    }

    results.push({
      segment: seg,
      subscribed,
      healthMetric,
      delta: Math.round((healthMetric - priorHealth) * 10) / 10,
      netMovement,
    });
  }

  return results;
}

/**
 * Get movement data (up/stayed/down) for the movement bar.
 */
export async function getUsageMovement(
  periodWeeks = 4,
  segment: Segment | "all" = "all"
): Promise<{
  movedUp: number;
  stayed: number;
  slippedDown: number;
  net: number;
  topFlows: { from: string; to: string; count: number }[];
}> {
  const pool = getPool();
  const segs: Segment[] = segment === "all" ? ["members", "sky3", "tv"] : [segment];
  const segList = segs.map(s => `'${s}'`).join(",");

  // Get latest transition period
  const { rows: periodRows } = await pool.query(`
    SELECT period_start FROM member_tier_transitions
    WHERE segment IN (${segList})
    ORDER BY period_start DESC LIMIT 1
  `);

  if (!periodRows[0]) {
    return { movedUp: 0, stayed: 0, slippedDown: 0, net: 0, topFlows: [] };
  }

  const ps = periodRows[0].period_start;

  const { rows } = await pool.query(`
    SELECT
      COUNT(*) FILTER (WHERE direction = 'up') AS moved_up,
      COUNT(*) FILTER (WHERE direction = 'same') AS stayed,
      COUNT(*) FILTER (WHERE direction = 'down') AS slipped_down
    FROM member_tier_transitions
    WHERE segment IN (${segList})
      AND period_start = $1::date
      AND subscribed_both = true
  `, [ps]);

  const movedUp = Number(rows[0]?.moved_up ?? 0);
  const stayed = Number(rows[0]?.stayed ?? 0);
  const slippedDown = Number(rows[0]?.slipped_down ?? 0);

  // Top flows
  const { rows: flowRows } = await pool.query(`
    SELECT prior_tier, current_tier, COUNT(*) AS cnt
    FROM member_tier_transitions
    WHERE segment IN (${segList})
      AND period_start = $1::date
      AND subscribed_both = true
      AND direction != 'same'
    GROUP BY prior_tier, current_tier
    ORDER BY cnt DESC
    LIMIT 5
  `, [ps]);

  const topFlows = flowRows.map((r: { prior_tier: string; current_tier: string; cnt: string }) => ({
    from: r.prior_tier,
    to: r.current_tier,
    count: Number(r.cnt),
  }));

  return { movedUp, stayed, slippedDown, net: movedUp - slippedDown, topFlows };
}

/**
 * Get action table data — individual members with their tier info.
 */
export async function getUsageMembers(params: {
  segment: Segment;
  periodWeeks?: number;
  filter?: "at_risk" | "newly_on_target" | "dormant" | "improving" | null;
  sortBy?: string;
  sortDir?: "asc" | "desc";
  page?: number;
  perPage?: number;
}): Promise<{
  members: {
    email: string;
    name: string;
    currentTier: string;
    priorTier: string;
    direction: string;
    currentVisits: number;
    priorVisits: number;
  }[];
  total: number;
  page: number;
}> {
  const pool = getPool();
  const { segment, filter, page = 1, perPage = 25 } = params;

  // TV uses cycle-anchored tiers so the member-table matches the bars.
  // Sky3 has its own dedicated band-list endpoint; only TV is rerouted here.
  if (segment === "tv") {
    return getTvUsageMembersFromCycle({ filter, page, perPage });
  }

  // Get latest transition period for this segment
  const { rows: periodRows } = await pool.query(`
    SELECT period_start FROM member_tier_transitions
    WHERE segment = $1
    ORDER BY period_start DESC LIMIT 1
  `, [segment]);

  if (!periodRows[0]) {
    return { members: [], total: 0, page };
  }

  const ps = periodRows[0].period_start;
  const targetTiers = TARGET_TIERS[segment].map(t => `'${t}'`).join(",");

  // Build filter conditions
  let filterClause = "";
  if (filter === "at_risk") {
    filterClause = `AND prior_tier IN (${targetTiers}) AND current_tier NOT IN (${targetTiers})`;
  } else if (filter === "newly_on_target") {
    filterClause = `AND prior_tier NOT IN (${targetTiers}) AND current_tier IN (${targetTiers})`;
  } else if (filter === "dormant") {
    const dormantTiers = segment === "members" ? "'dormant'" : segment === "sky3" ? "'not_using'" : "'inactive'";
    filterClause = `AND current_tier IN (${dormantTiers})`;
  } else if (filter === "improving") {
    filterClause = `AND direction = 'up'`;
  }

  // Count total
  const { rows: countRows } = await pool.query(`
    SELECT COUNT(*) AS cnt
    FROM member_tier_transitions
    WHERE segment = $1 AND period_start = $2::date AND subscribed_both = true
    ${filterClause}
  `, [segment, ps]);
  const total = Number(countRows[0]?.cnt ?? 0);

  // Fetch page
  const offset = (page - 1) * perPage;
  const { rows } = await pool.query(`
    SELECT
      member_email AS email,
      member_name AS name,
      current_tier,
      prior_tier,
      direction,
      current_visits,
      prior_visits
    FROM member_tier_transitions
    WHERE segment = $1 AND period_start = $2::date AND subscribed_both = true
    ${filterClause}
    ORDER BY
      CASE direction WHEN 'down' THEN 0 WHEN 'same' THEN 1 WHEN 'up' THEN 2 END,
      current_visits DESC
    LIMIT $3 OFFSET $4
  `, [segment, ps, perPage, offset]);

  // Batch-fetch 8-week sparklines for all members in the page (avoid N+1)
  const emails = rows.map((r: { email: string }) => r.email);
  const sparklineMap = new Map<string, number[]>();

  if (emails.length > 0) {
    const eightWeeksAgo = weeksAgo(8);
    const { rows: sparkRows } = await pool.query(`
      SELECT member_email, week_start, visit_count
      FROM member_weekly_visits
      WHERE member_email = ANY($1)
        AND segment = $2
        AND week_start >= $3::date
      ORDER BY member_email, week_start
    `, [emails, segment, eightWeeksAgo]);

    // Group by member
    for (const sr of sparkRows) {
      const em = sr.member_email as string;
      if (!sparklineMap.has(em)) sparklineMap.set(em, []);
      sparklineMap.get(em)!.push(Number(sr.visit_count));
    }
  }

  return {
    members: rows.map((r: {
      email: string; name: string; current_tier: string;
      prior_tier: string; direction: string; current_visits: number; prior_visits: number;
    }) => ({
      email: r.email,
      name: r.name || r.email,
      currentTier: r.current_tier,
      priorTier: r.prior_tier,
      direction: r.direction,
      currentVisits: r.current_visits,
      priorVisits: r.prior_visits,
      sparkline: sparklineMap.get(r.email) ?? [],
    })),
    total,
    page,
  };
}

/**
 * TV action-table backed by cycle-anchored tiers — keeps the table consistent
 * with the bar chart (both bucket members by their last completed billing
 * cycle, not a calendar week).
 */
async function getTvUsageMembersFromCycle(params: {
  filter?: "at_risk" | "newly_on_target" | "dormant" | "improving" | null;
  page?: number;
  perPage?: number;
}): Promise<{
  members: {
    email: string;
    name: string;
    currentTier: string;
    priorTier: string;
    direction: string;
    currentVisits: number;
    priorVisits: number;
    sparkline?: number[];
  }[];
  total: number;
  page: number;
}> {
  const pool = getPool();
  const { filter, page = 1, perPage = 25 } = params;

  const { stableEmails } = await getStableTvCohort(pool);
  const cycleRows = await getTvCycleTiers(pool, stableEmails);

  const targetSet = new Set(TARGET_TIERS.tv ?? []);
  const directionFor = (cur: string, pri: string | null): string => {
    if (pri === null) return "same";
    const ci = TV_TIER_ORDER.indexOf(cur);
    const pi = TV_TIER_ORDER.indexOf(pri);
    if (ci > pi) return "up";
    if (ci < pi) return "down";
    return "same";
  };

  const filtered = cycleRows.filter(r => {
    if (!filter) return true;
    const dir = directionFor(r.tier, r.prior_tier);
    if (filter === "at_risk") {
      return r.prior_tier !== null && targetSet.has(r.prior_tier) && !targetSet.has(r.tier);
    }
    if (filter === "newly_on_target") {
      return r.prior_tier !== null && !targetSet.has(r.prior_tier) && targetSet.has(r.tier);
    }
    if (filter === "dormant") return r.tier === "inactive";
    if (filter === "improving") return dir === "up";
    return true;
  });

  // Stable ordering: down first, then same, then up; within each, higher visits first.
  filtered.sort((a, b) => {
    const dirOrder = (d: string) => (d === "down" ? 0 : d === "same" ? 1 : 2);
    const da = dirOrder(directionFor(a.tier, a.prior_tier));
    const db = dirOrder(directionFor(b.tier, b.prior_tier));
    if (da !== db) return da - db;
    return b.total_visits - a.total_visits;
  });

  const total = filtered.length;
  const offset = (page - 1) * perPage;
  const pageRows = filtered.slice(offset, offset + perPage);
  if (pageRows.length === 0) return { members: [], total, page };

  const emails = pageRows.map(r => r.member_email);

  // Names (latest from auto_renews)
  const { rows: nameRows } = await pool.query(`
    SELECT DISTINCT ON (LOWER(customer_email))
      LOWER(customer_email) AS email, customer_name AS name
    FROM auto_renews
    WHERE LOWER(customer_email) = ANY($1)
    ORDER BY LOWER(customer_email), id DESC
  `, [emails]);
  const nameMap = new Map<string, string>();
  for (const nr of nameRows) nameMap.set(nr.email as string, (nr.name as string) || "");

  // 8-week visit sparklines from member_weekly_visits (independent calendar trend)
  const sparklineMap = new Map<string, number[]>();
  const eightWeeksAgo = weeksAgo(8);
  const { rows: sparkRows } = await pool.query(`
    SELECT member_email, week_start, visit_count
    FROM member_weekly_visits
    WHERE member_email = ANY($1)
      AND segment = 'tv'
      AND week_start >= $2::date
    ORDER BY member_email, week_start
  `, [emails, eightWeeksAgo]);
  for (const sr of sparkRows) {
    const em = sr.member_email as string;
    if (!sparklineMap.has(em)) sparklineMap.set(em, []);
    sparklineMap.get(em)!.push(Number(sr.visit_count));
  }

  return {
    members: pageRows.map(r => ({
      email: r.member_email,
      name: nameMap.get(r.member_email) || r.member_email,
      currentTier: r.tier,
      priorTier: r.prior_tier ?? r.tier,
      direction: directionFor(r.tier, r.prior_tier),
      currentVisits: r.total_visits,
      priorVisits: r.prior_visits ?? 0,
      sparkline: sparklineMap.get(r.member_email) ?? [],
    })),
    total,
    page,
  };
}

/**
 * Export members as CSV data.
 */
export async function exportUsageMembers(params: {
  segment: Segment;
  periodWeeks?: number;
  filter?: "at_risk" | "newly_on_target" | "dormant" | "improving" | null;
}): Promise<string> {
  const result = await getUsageMembers({ ...params, page: 1, perPage: 100000 });

  const header = "name,email,segment,current_tier,previous_tier,direction,visits_current,visits_previous";
  const rows = result.members.map(m =>
    [
      `"${(m.name || "").replace(/"/g, '""')}"`,
      m.email,
      params.segment,
      TIER_DISPLAY_LABELS[m.currentTier] || m.currentTier,
      TIER_DISPLAY_LABELS[m.priorTier] || m.priorTier,
      m.direction,
      m.currentVisits,
      m.priorVisits,
    ].join(",")
  );

  return [header, ...rows].join("\r\n");
}

/**
 * Sky3-specific: get tier distribution for revenue opportunity table.
 */
export async function getSky3TierDistribution(): Promise<{
  tier: string;
  count: number;
  pct: number;
}[]> {
  const pool = getPool();
  const periodStart = weeksAgo(4);
  const { stableEmails: s3Emails } = await getStableSky3Cohort(pool, periodStart, 4);
  const tiers = await getSky3CycleTiers(pool, s3Emails);
  const tierCounts: Record<string, number> = {};
  for (const r of tiers) tierCounts[r.tier] = (tierCounts[r.tier] || 0) + 1;
  const total = tiers.length;

  return SKY3_TIER_ORDER.map(tier => ({
    tier,
    count: tierCounts[tier] || 0,
    pct: total > 0 ? Math.round(((tierCounts[tier] || 0) / total) * 1000) / 10 : 0,
  }));
}

/**
 * TV-specific: get engagement distribution with prior-cycle comparison.
 *
 * Cycle-anchored — each member is bucketed by their visits in their own last
 * completed billing cycle. `priorCount` comes from the same members' prior
 * cycle (members with only one completed cycle don't contribute to prior).
 */
export async function getTvEngagementDistribution(): Promise<{
  tier: string;
  count: number;
  pct: number;
  priorCount: number;
}[]> {
  const pool = getPool();
  const { stableEmails } = await getStableTvCohort(pool);
  const cycleRows = await getTvCycleTiers(pool, stableEmails);

  const total = cycleRows.length;
  const curCounts: Record<string, number> = {};
  const priCounts: Record<string, number> = {};
  for (const r of cycleRows) {
    curCounts[r.tier] = (curCounts[r.tier] || 0) + 1;
    if (r.prior_tier) priCounts[r.prior_tier] = (priCounts[r.prior_tier] || 0) + 1;
  }

  return TV_TIER_ORDER.map(tier => {
    const count = curCounts[tier] || 0;
    return {
      tier,
      count,
      pct: total > 0 ? Math.round((count / total) * 1000) / 10 : 0,
      priorCount: priCounts[tier] || 0,
    };
  });
}

/**
 * Get week annotations.
 */
export async function getAnnotations(weeks = 12): Promise<{ week: string; label: string }[]> {
  const pool = getPool();
  const startWeek = weeksAgo(weeks);
  const { rows } = await pool.query(`
    SELECT week_start AS week, label FROM week_annotations
    WHERE week_start >= $1::date
    ORDER BY week_start
  `, [startWeek]);
  return rows as { week: string; label: string }[];
}

/**
 * Create a week annotation.
 */
export async function createAnnotation(weekStart: string, label: string): Promise<{ id: number; weekStart: string; label: string }> {
  const pool = getPool();
  const { rows } = await pool.query(`
    INSERT INTO week_annotations (week_start, label)
    VALUES ($1::date, $2)
    ON CONFLICT (week_start) DO UPDATE SET label = EXCLUDED.label
    RETURNING id, week_start, label
  `, [weekStart, label]);
  return { id: rows[0].id, weekStart: rows[0].week_start, label: rows[0].label };
}


// ── Sky3 Distribution (redesigned page) ─────────────────────

export interface Sky3BandData {
  count: number;
  pct: number;
}

export interface Sky3CohortInfo {
  stable_count: number;
  excluded: { partial_cycle: number; paused: number; pending_cancel: number };
}

export interface Sky3DistributionResponse {
  periodDays: number;
  cohort: Sky3CohortInfo;
  current: Record<string, Sky3BandData>;
  total: number;
}

/**
 * Get the stable Sky3 cohort — actively-subscribed members eligible for a
 * usage-distribution measurement, excluding paused and pending-cancel members
 * (whose visit pattern would be misleading) and members whose only Sky3 sub
 * overlaps with an active MEMBER sub (counted under Members).
 *
 * Note: this function intentionally does NOT exclude "new joins" by signup
 * date. Whether a member has a measurable cycle is decided downstream in
 * `getSky3CycleTiers`, which requires a ≥21-day completed billing cycle.
 * Members filtered out there are reported as `excluded.partial_cycle`.
 */
async function getStableSky3Cohort(
  pool: import("pg").Pool,
  _periodStart: string,
  _periodWeeks: number
): Promise<{ stableEmails: Set<string>; cohort: Sky3CohortInfo }> {
  // All Sky3 emails with their state — uses canonical ACTIVE_STATES (includes Invalid:
  // pass-based subscribers who used all 3 classes are still subscribed and should be
  // counted in usage analytics, not silently dropped).
  const { rows: activeRows } = await pool.query(`
    SELECT DISTINCT ON (LOWER(a.customer_email))
      LOWER(a.customer_email) AS email, a.plan_state, a.created_at
    FROM auto_renews a
    WHERE a.plan_state IN (${ACTIVE_STATES_SQL})
      AND a.plan_category = 'SKY3'
      AND a.customer_email IS NOT NULL
      AND (a.canceled_at IS NULL OR a.canceled_at::date > CURRENT_DATE)
      AND NOT EXISTS (
        SELECT 1 FROM auto_renews m
        WHERE LOWER(m.customer_email) = LOWER(a.customer_email)
          AND m.plan_category = 'MEMBER'
          AND m.plan_state IN (${ACTIVE_STATES_SQL})
      )
    ORDER BY LOWER(a.customer_email), a.id DESC
  `);

  const pausedEmails = new Set<string>();
  const pendingCancelEmails = new Set<string>();
  const allActiveEmails = new Set<string>();

  for (const r of activeRows) {
    const email = r.email as string;
    allActiveEmails.add(email);
    if (r.plan_state === "Paused") pausedEmails.add(email);
    if (r.plan_state === "Pending Cancel") pendingCancelEmails.add(email);
  }

  // Stable = active and not paused/pending cancel. Cycle-eligibility
  // (≥21-day completed billing cycle) is enforced downstream.
  const stableEmails = new Set<string>();
  for (const email of allActiveEmails) {
    if (!pausedEmails.has(email) && !pendingCancelEmails.has(email)) {
      stableEmails.add(email);
    }
  }

  return {
    stableEmails,
    cohort: {
      stable_count: stableEmails.size,
      excluded: {
        partial_cycle: 0, // populated by caller after cycle resolution
        paused: pausedEmails.size,
        pending_cancel: pendingCancelEmails.size,
      },
    },
  };
}

// ── Sky3 Movement (Churn-Risk Framing) ─────────────────────

const RISK_BANDS = ["not_using", "barely_using", "getting_there"];
const SUCCESS_BANDS = ["full_use", "wants_more"];

export interface Sky3Transition {
  from: string;
  to: string;
  count: number;
}

export interface Sky3MovementResponse {
  period_days: number;
  boundary_crossings: {
    into_success: { count: number; transitions: Sky3Transition[] };
    into_risk: { count: number; transitions: Sky3Transition[] };
  };
  within_risk: {
    improving: { count: number; transitions: Sky3Transition[] };
    declining: { count: number; transitions: Sky3Transition[] };
  };
  within_success: {
    improving: { count: number; transitions: Sky3Transition[] };
    declining: { count: number; transitions: Sky3Transition[] };
  };
  stable: { count: number };
  cohort_size: number;
}

export interface Sky3PageData {
  distribution: Sky3DistributionResponse;
  movement: Sky3MovementResponse;
}

/**
 * Resolve each Sky3 member's last completed billing cycle and the cycle before
 * it from `orders`, then count in-person visits within each window.
 *
 * Why per-member cycles: Sky3 plans grant 3 passes per billing month, but each
 * member's billing day is different. A fixed calendar window (e.g. last 28
 * days) splits cycles unfairly — a member who reliably uses all 3 passes can
 * land in any bucket depending on how their cycle straddles the window. By
 * anchoring to each member's actual cycle, the bucket reflects real consumption
 * over a complete period the member had full opportunity to consume.
 *
 * Cycle derivation:
 *   - Renewal orders: `revenue_category IN ('SKY3','SKYHIGH3','SKY3 NEW')`
 *     with `total > 0` (the family of 3-pack plan SKUs Union charges monthly).
 *   - last_cycle_end   = most recent renewal order's created_at
 *   - last_cycle_start = second-most-recent renewal order's created_at,
 *                        falling back to max(signup, last_cycle_end - 1 month)
 *                        when only one renewal exists.
 *   - prior_cycle_*    = the cycle before the last completed one; null when
 *                        fewer than 2 renewals exist.
 *
 * Returns one row per member with at least one renewal order. Members without
 * any renewal data (brand-new signups, comp accounts) are filtered out — the
 * caller can compute the excluded count via `cohort.size - rows.length`.
 *
 * Visits exclude TV passes (pass NOT ILIKE '%TV%') so the count reflects only
 * in-studio class consumption that draws from the 3-pack.
 */
interface Sky3CycleTierRow {
  member_email: string;
  segment: "sky3";
  last_cycle_start: string;
  last_cycle_end: string;
  total_visits: number;
  tier: string;
  prior_cycle_start: string | null;
  prior_cycle_end: string | null;
  prior_visits: number | null;
  prior_tier: string | null;
}

async function getSky3CycleTiers(
  pool: import("pg").Pool,
  emailSet: Set<string>
): Promise<Sky3CycleTierRow[]> {
  if (emailSet.size === 0) return [];
  const emailList = Array.from(emailSet);

  const { rows } = await pool.query(`
    WITH cohort AS (SELECT DISTINCT UNNEST($1::text[]) AS email),
    billings_raw AS (
      SELECT
        LOWER(o.email) AS email,
        o.created_at AS billing_date,
        LAG(o.created_at) OVER (
          PARTITION BY LOWER(o.email)
          ORDER BY o.created_at ASC, o.id ASC
        ) AS prev_billing_date
      FROM orders o
      JOIN cohort c ON LOWER(o.email) = c.email
      WHERE o.total > 0
        AND o.revenue_category IN ('SKY3', 'SKYHIGH3', 'SKY3 NEW')
    ),
    billings AS (
      SELECT
        email,
        billing_date,
        ROW_NUMBER() OVER (
          PARTITION BY email
          ORDER BY billing_date DESC
        ) AS rn
      FROM billings_raw
      WHERE prev_billing_date IS NULL
         OR (billing_date::date - prev_billing_date::date) >= 21
    ),
    sub_anchor AS (
      SELECT DISTINCT ON (LOWER(customer_email))
        LOWER(customer_email) AS email,
        created_at AS sub_created_at
      FROM auto_renews
      WHERE plan_category = 'SKY3' AND customer_email IS NOT NULL
      ORDER BY LOWER(customer_email), id DESC
    ),
    cycles AS (
      SELECT
        c.email,
        b1.billing_date AS last_cycle_end,
        COALESCE(
          b2.billing_date,
          GREATEST(s.sub_created_at, (b1.billing_date - INTERVAL '1 month')::date)
        ) AS last_cycle_start,
        b2.billing_date AS prior_cycle_end,
        COALESCE(b3.billing_date, (b2.billing_date - INTERVAL '1 month')::date) AS prior_cycle_start
      FROM cohort c
      LEFT JOIN billings b1 ON b1.email = c.email AND b1.rn = 1
      LEFT JOIN billings b2 ON b2.email = c.email AND b2.rn = 2
      LEFT JOIN billings b3 ON b3.email = c.email AND b3.rn = 3
      LEFT JOIN sub_anchor s ON s.email = c.email
      WHERE b1.billing_date IS NOT NULL
    ),
    qualified_cycles AS (
      -- Only keep members whose last cycle is at least ~4 weeks long.
      -- Filters out single-billing partial first cycles (signup < 21 days
      -- before first renewal) and anomalous mid-cycle billing retries.
      SELECT * FROM cycles
      WHERE (last_cycle_end - last_cycle_start) >= 21
    )
    SELECT
      cy.email AS member_email,
      cy.last_cycle_start::text AS last_cycle_start,
      cy.last_cycle_end::text AS last_cycle_end,
      cy.prior_cycle_start::text AS prior_cycle_start,
      cy.prior_cycle_end::text AS prior_cycle_end,
      COALESCE((
        SELECT COUNT(*)
        FROM registrations r
        WHERE LOWER(r.email) = cy.email
          AND r.attended_at >= cy.last_cycle_start
          AND r.attended_at < cy.last_cycle_end
          AND r.state IN ('redeemed', 'confirmed')
          AND (r.pass IS NULL OR r.pass NOT ILIKE '%TV%')
      ), 0)::int AS last_visits,
      CASE
        WHEN cy.prior_cycle_start IS NOT NULL AND cy.prior_cycle_end IS NOT NULL THEN
          COALESCE((
            SELECT COUNT(*)
            FROM registrations r
            WHERE LOWER(r.email) = cy.email
              AND r.attended_at >= cy.prior_cycle_start
              AND r.attended_at < cy.prior_cycle_end
              AND r.state IN ('redeemed', 'confirmed')
              AND (r.pass IS NULL OR r.pass NOT ILIKE '%TV%')
          ), 0)::int
        ELSE NULL
      END AS prior_visits
    FROM qualified_cycles cy
  `, [emailList]);

  return rows.map((r: Record<string, unknown>) => {
    const lastVisits = Number(r.last_visits ?? 0);
    const priorVisitsRaw = r.prior_visits;
    const priorVisits = priorVisitsRaw === null || priorVisitsRaw === undefined
      ? null
      : Number(priorVisitsRaw);
    return {
      member_email: r.member_email as string,
      segment: "sky3" as const,
      last_cycle_start: r.last_cycle_start as string,
      last_cycle_end: r.last_cycle_end as string,
      total_visits: lastVisits,
      tier: assignTier("sky3", lastVisits),
      prior_cycle_start: (r.prior_cycle_start as string | null) ?? null,
      prior_cycle_end: (r.prior_cycle_end as string | null) ?? null,
      prior_visits: priorVisits,
      prior_tier: priorVisits === null ? null : assignTier("sky3", priorVisits),
    };
  });
}

/**
 * Get all Sky3 page data in a single call — distribution + movement.
 * Shares cohort and tier queries to avoid redundant DB calls.
 */
export async function getSky3PageData(periodWeeks = 4): Promise<Sky3PageData> {
  const pool = getPool();
  const periodDays = periodWeeks * 7;
  const periodStart = weeksAgo(periodWeeks);

  const { stableEmails, cohort } = await getStableSky3Cohort(pool, periodStart, periodWeeks);
  const cycleTiers = await getSky3CycleTiers(pool, stableEmails);

  // Members in the active cohort but without a ≥21-day completed billing
  // cycle — too new to measure, or a billing anomaly.
  const partialCycle = stableEmails.size - cycleTiers.length;
  const enrichedCohort: Sky3CohortInfo = {
    stable_count: cycleTiers.length,
    excluded: { ...cohort.excluded, partial_cycle: partialCycle },
  };

  // ── Distribution ──
  const total = cycleTiers.length;
  const current: Record<string, Sky3BandData> = {};
  const tierCounts: Record<string, number> = {};
  for (const r of cycleTiers) {
    tierCounts[r.tier] = (tierCounts[r.tier] || 0) + 1;
  }
  for (const band of SKY3_TIER_ORDER) {
    const count = tierCounts[band] || 0;
    current[band] = { count, pct: total > 0 ? Math.round((count / total) * 1000) / 10 : 0 };
  }

  // ── Movement ──
  // Compares each member's last completed cycle vs the cycle before it.
  // Members with only one completed cycle (prior_tier === null) have no
  // baseline to compare against, so they're excluded from movement counts.

  const buckets: Record<string, Record<string, number>> = {
    boundary_into_success: {},
    boundary_into_risk: {},
    within_risk_improving: {},
    within_risk_declining: {},
    within_success_improving: {},
    within_success_declining: {},
  };
  let stableCount = 0;
  let movementCohortSize = 0;

  for (const r of cycleTiers) {
    const curBand = r.tier;
    const priBand = r.prior_tier;
    if (priBand === null) continue;
    movementCohortSize++;

    if (curBand === priBand) {
      stableCount++;
      continue;
    }

    const priInRisk = RISK_BANDS.includes(priBand);
    const curInRisk = RISK_BANDS.includes(curBand);
    const priInSuccess = SUCCESS_BANDS.includes(priBand);
    const curInSuccess = SUCCESS_BANDS.includes(curBand);
    const curIdx = SKY3_TIER_ORDER.indexOf(curBand);
    const priIdx = SKY3_TIER_ORDER.indexOf(priBand);
    const key = `${priBand}|${curBand}`;

    if (priInRisk && curInSuccess) {
      // Crossed UP into using zone
      buckets.boundary_into_success[key] = (buckets.boundary_into_success[key] || 0) + 1;
    } else if (priInSuccess && curInRisk) {
      // Crossed DOWN into risk zone
      buckets.boundary_into_risk[key] = (buckets.boundary_into_risk[key] || 0) + 1;
    } else if (priInRisk && curInRisk) {
      // Within risk zone
      if (curIdx > priIdx) {
        buckets.within_risk_improving[key] = (buckets.within_risk_improving[key] || 0) + 1;
      } else {
        buckets.within_risk_declining[key] = (buckets.within_risk_declining[key] || 0) + 1;
      }
    } else if (priInSuccess && curInSuccess) {
      // Within using zone
      if (curIdx > priIdx) {
        buckets.within_success_improving[key] = (buckets.within_success_improving[key] || 0) + 1;
      } else {
        buckets.within_success_declining[key] = (buckets.within_success_declining[key] || 0) + 1;
      }
    }
  }

  const toTransitions = (map: Record<string, number>): Sky3Transition[] =>
    Object.entries(map)
      .map(([key, count]) => {
        const [from, to] = key.split("|");
        return { from, to, count };
      })
      .sort((a, b) => b.count - a.count);

  const sumCounts = (map: Record<string, number>) => Object.values(map).reduce((s, c) => s + c, 0);

  const movement: Sky3MovementResponse = {
    period_days: periodWeeks * 7,
    boundary_crossings: {
      into_success: { count: sumCounts(buckets.boundary_into_success), transitions: toTransitions(buckets.boundary_into_success) },
      into_risk: { count: sumCounts(buckets.boundary_into_risk), transitions: toTransitions(buckets.boundary_into_risk) },
    },
    within_risk: {
      improving: { count: sumCounts(buckets.within_risk_improving), transitions: toTransitions(buckets.within_risk_improving) },
      declining: { count: sumCounts(buckets.within_risk_declining), transitions: toTransitions(buckets.within_risk_declining) },
    },
    within_success: {
      improving: { count: sumCounts(buckets.within_success_improving), transitions: toTransitions(buckets.within_success_improving) },
      declining: { count: sumCounts(buckets.within_success_declining), transitions: toTransitions(buckets.within_success_declining) },
    },
    stable: { count: stableCount },
    cohort_size: movementCohortSize,
  };

  return {
    distribution: { periodDays, cohort: enrichedCohort, current, total },
    movement,
  };
}

/** @deprecated Use getSky3PageData instead */
export async function getSky3Distribution(periodWeeks = 4): Promise<Sky3DistributionResponse> {
  const { distribution } = await getSky3PageData(periodWeeks);
  return distribution;
}

/** @deprecated Use getSky3PageData instead */
export async function getSky3Movement(periodWeeks = 4): Promise<Sky3MovementResponse> {
  const { movement } = await getSky3PageData(periodWeeks);
  return movement;
}

// Movement group types for the members endpoint
type MovementGroup =
  | "boundary_into_success"
  | "boundary_into_risk"
  | "within_risk_improving"
  | "within_risk_declining"
  | "within_success_improving"
  | "within_success_declining";

/**
 * Get Sky3 movement members for detail slide-out.
 * Supports group parameter for churn-risk tier filtering.
 */
export async function getSky3MovementMembers(params: {
  group: MovementGroup;
  periodWeeks?: number;
  from?: string;
  to?: string;
  fieldsOnly?: "email";
  page?: number;
  perPage?: number;
}): Promise<{
  members: { name: string; email: string; prior_band: string; current_band: string; prior_visits: number; current_visits: number }[];
  total: number;
  page: number;
}> {
  const pool = getPool();
  const { group, periodWeeks = 4, from, to, fieldsOnly, page = 1, perPage = 25 } = params;
  const periodStart = weeksAgo(periodWeeks);

  const { stableEmails } = await getStableSky3Cohort(pool, periodStart, periodWeeks);
  const cycleTiers = await getSky3CycleTiers(pool, stableEmails);

  // Filter by group — only members with both a current and prior cycle qualify
  // for movement comparison.
  const matched: { email: string; priorBand: string; currentBand: string; priorVisits: number; currentVisits: number }[] = [];
  for (const r of cycleTiers) {
    if (r.prior_tier === null || r.prior_visits === null) continue;
    const cur = { tier: r.tier, visits: r.total_visits };
    const pri = { tier: r.prior_tier, visits: r.prior_visits };

    if (cur.tier === pri.tier) continue; // stable, skip

    const priInRisk = RISK_BANDS.includes(pri.tier);
    const curInRisk = RISK_BANDS.includes(cur.tier);
    const priInSuccess = SUCCESS_BANDS.includes(pri.tier);
    const curInSuccess = SUCCESS_BANDS.includes(cur.tier);
    const curIdx = SKY3_TIER_ORDER.indexOf(cur.tier);
    const priIdx = SKY3_TIER_ORDER.indexOf(pri.tier);

    let memberGroup: MovementGroup | null = null;
    if (priInRisk && curInSuccess) memberGroup = "boundary_into_success";
    else if (priInSuccess && curInRisk) memberGroup = "boundary_into_risk";
    else if (priInRisk && curInRisk && curIdx > priIdx) memberGroup = "within_risk_improving";
    else if (priInRisk && curInRisk && curIdx < priIdx) memberGroup = "within_risk_declining";
    else if (priInSuccess && curInSuccess && curIdx > priIdx) memberGroup = "within_success_improving";
    else if (priInSuccess && curInSuccess && curIdx < priIdx) memberGroup = "within_success_declining";

    if (memberGroup !== group) continue;
    if (from && pri.tier !== from) continue;
    if (to && cur.tier !== to) continue;

    matched.push({ email: r.member_email, priorBand: pri.tier, currentBand: cur.tier, priorVisits: pri.visits, currentVisits: cur.visits });
  }

  const total = matched.length;

  if (fieldsOnly === "email") {
    return {
      members: matched.map(m => ({ name: "", email: m.email, prior_band: m.priorBand, current_band: m.currentBand, prior_visits: m.priorVisits, current_visits: m.currentVisits })),
      total,
      page: 1,
    };
  }

  const offset = (page - 1) * perPage;
  const pageItems = matched.slice(offset, offset + perPage);
  if (pageItems.length === 0) return { members: [], total, page };

  const emails = pageItems.map(m => m.email);
  const { rows: nameRows } = await pool.query(`
    SELECT DISTINCT ON (LOWER(customer_email))
      LOWER(customer_email) AS email,
      customer_name AS name
    FROM auto_renews
    WHERE LOWER(customer_email) = ANY($1)
    ORDER BY LOWER(customer_email), id DESC
  `, [emails]);

  const nameMap = new Map<string, string>();
  for (const nr of nameRows) nameMap.set(nr.email as string, nr.name as string);

  return {
    members: pageItems.map(m => ({
      name: nameMap.get(m.email) || m.email,
      email: m.email,
      prior_band: m.priorBand,
      current_band: m.currentBand,
      prior_visits: m.priorVisits,
      current_visits: m.currentVisits,
    })),
    total,
    page,
  };
}

/**
 * Get Sky3 members by band (for side panel).
 * Computes band from visit_count at query time.
 */
export async function getSky3MembersByBand(params: {
  band: string;
  periodWeeks?: number;
  fieldsOnly?: "email";
  page?: number;
  perPage?: number;
}): Promise<{
  members: { name: string; email: string }[];
  total: number;
  page: number;
}> {
  const pool = getPool();
  const { band, periodWeeks = 4, fieldsOnly, page = 1, perPage = 25 } = params;
  const periodStart = weeksAgo(periodWeeks);

  // Get the stable cohort (same filter as the distribution bars)
  const { stableEmails } = await getStableSky3Cohort(pool, periodStart, periodWeeks);

  // Resolve each member's last completed billing cycle and visits within it
  const rows = await getSky3CycleTiers(pool, stableEmails);

  // Filter by band — cycle resolution already constrains to qualifying members
  const bandMembers = rows.filter(r => r.tier === band);
  const total = bandMembers.length;

  // Get names for paginated subset
  const offset = (page - 1) * perPage;
  const pageEmails = bandMembers.slice(offset, offset + perPage).map(r => r.member_email);

  if (fieldsOnly === "email") {
    // Return all emails (for Copy All Emails)
    return {
      members: bandMembers.map(r => ({ name: "", email: r.member_email })),
      total,
      page: 1,
    };
  }

  // Fetch names
  if (pageEmails.length === 0) return { members: [], total, page };

  const { rows: nameRows } = await pool.query(`
    SELECT DISTINCT ON (LOWER(customer_email))
      LOWER(customer_email) AS email,
      customer_name AS name
    FROM auto_renews
    WHERE LOWER(customer_email) = ANY($1)
    ORDER BY LOWER(customer_email), id DESC
  `, [pageEmails]);

  const nameMap = new Map<string, string>();
  for (const nr of nameRows) nameMap.set(nr.email as string, nr.name as string);

  return {
    members: pageEmails.map(em => ({
      name: nameMap.get(em) || em,
      email: em,
    })),
    total,
    page,
  };
}

// ── TV Distribution (cycle-anchored) ────────────────────────

export interface TvCohortInfo {
  stable_count: number;
  excluded: { partial_cycle: number; paused: number; pending_cancel: number };
}

export interface TvBandData {
  count: number;
  pct: number;
  priorCount: number;
}

export interface TvDistributionResponse {
  periodDays: number;
  cohort: TvCohortInfo;
  current: Record<string, TvBandData>;
  total: number;
  // Per-tier rows in stable order, suitable for the bar chart consumer.
  tiers: { tier: string; count: number; pct: number; priorCount: number }[];
}

export interface TvTransition {
  from: string;
  to: string;
  count: number;
}

export interface TvMovementResponse {
  period_days: number;
  boundary_crossings: {
    into_success: { count: number; transitions: TvTransition[] };
    into_risk: { count: number; transitions: TvTransition[] };
  };
  within_risk: {
    improving: { count: number; transitions: TvTransition[] };
    declining: { count: number; transitions: TvTransition[] };
  };
  within_success: {
    improving: { count: number; transitions: TvTransition[] };
    declining: { count: number; transitions: TvTransition[] };
  };
  stable: { count: number };
  cohort_size: number;
}

export interface TvPageData {
  distribution: TvDistributionResponse;
  movement: TvMovementResponse;
}

const TV_RISK_BANDS = ["inactive", "light"];
const TV_SUCCESS_BANDS = ["active", "engaged"];

/**
 * Active TV subscribers eligible for usage measurement, excluding paused and
 * pending-cancel members (whose engagement signal would be misleading).
 *
 * Cycle eligibility (≥21-day completed billing cycle, including monthly and
 * annual variants) is enforced downstream in `getTvCycleTiers`. Members
 * filtered out there are reported as `excluded.partial_cycle`.
 */
async function getStableTvCohort(
  pool: import("pg").Pool
): Promise<{ stableEmails: Set<string>; cohort: TvCohortInfo }> {
  const { rows: activeRows } = await pool.query(`
    SELECT DISTINCT ON (LOWER(a.customer_email))
      LOWER(a.customer_email) AS email, a.plan_state
    FROM auto_renews a
    WHERE a.plan_state IN (${ACTIVE_STATES_SQL})
      AND a.plan_category = 'SKY_TING_TV'
      AND a.customer_email IS NOT NULL
      AND (a.canceled_at IS NULL OR a.canceled_at::date > CURRENT_DATE)
    ORDER BY LOWER(a.customer_email), a.id DESC
  `);

  const pausedEmails = new Set<string>();
  const pendingCancelEmails = new Set<string>();
  const allActiveEmails = new Set<string>();
  for (const r of activeRows) {
    const email = r.email as string;
    allActiveEmails.add(email);
    if (r.plan_state === "Paused") pausedEmails.add(email);
    if (r.plan_state === "Pending Cancel") pendingCancelEmails.add(email);
  }

  const stableEmails = new Set<string>();
  for (const email of allActiveEmails) {
    if (!pausedEmails.has(email) && !pendingCancelEmails.has(email)) {
      stableEmails.add(email);
    }
  }

  return {
    stableEmails,
    cohort: {
      stable_count: stableEmails.size,
      excluded: {
        partial_cycle: 0, // populated by caller after cycle resolution
        paused: pausedEmails.size,
        pending_cancel: pendingCancelEmails.size,
      },
    },
  };
}

/**
 * For each TV member, resolve the last completed billing cycle and the cycle
 * before it, then count TV registrations in each window.
 *
 * Why join on `union_pass_id` ↔ `subscription_pass_id` instead of
 * `revenue_category`: TV renewal orders show up under many category strings
 * — `'SKY TING TV'`, `'Founding Member Annual '` (trailing space),
 * `'Uncategorized'`, `'NEW SUBSCRIBER SPECIAL'`, etc. The `subscription_pass_id`
 * column always carries Union's subscription identifier on a renewal charge,
 * regardless of category. Joining on it is the canonical way to find a
 * subscription's billing history (verified against Founding Member Annual
 * subs whose $240 charges sit under category `'Founding Member Annual'`).
 *
 * Window selection adapts to cycle cadence:
 *   - Monthly (21-90 day cycle): natural billing-to-billing window [b2, b1)
 *   - Annual / very irregular (>90 days): last 28 days before renewal
 *     [b1 - 28d, b1) — a year-long window would dilute engagement signal
 *   - Single billing: fall back to [max(signup, b1 - 28d), b1)
 *   - <21 day cycle or no billings: excluded
 *
 * Visits exclude non-TV passes (`pass ILIKE '%TV%'`) so the count reflects
 * only digital streaming engagement.
 */
interface TvCycleTierRow {
  member_email: string;
  segment: "tv";
  last_cycle_start: string;
  last_cycle_end: string;
  total_visits: number;
  tier: string;
  prior_cycle_start: string | null;
  prior_cycle_end: string | null;
  prior_visits: number | null;
  prior_tier: string | null;
}

async function getTvCycleTiers(
  pool: import("pg").Pool,
  emailSet: Set<string>
): Promise<TvCycleTierRow[]> {
  if (emailSet.size === 0) return [];
  const emailList = Array.from(emailSet);

  const { rows } = await pool.query(`
    WITH cohort AS (SELECT DISTINCT UNNEST($1::text[]) AS email),
    -- Every TV subscription pass id this email has ever held
    tv_pass_ids AS (
      SELECT DISTINCT LOWER(a.customer_email) AS email, a.union_pass_id
      FROM auto_renews a
      JOIN cohort c ON LOWER(a.customer_email) = c.email
      WHERE a.plan_category = 'SKY_TING_TV'
        AND a.union_pass_id IS NOT NULL AND a.union_pass_id <> ''
    ),
    billings AS (
      SELECT t.email, o.created_at AS billing_date,
        ROW_NUMBER() OVER (
          PARTITION BY t.email
          ORDER BY o.created_at DESC, o.id DESC
        ) AS rn
      FROM tv_pass_ids t
      JOIN orders o ON o.subscription_pass_id = t.union_pass_id
      WHERE o.total > 0
    ),
    sub_anchor AS (
      SELECT DISTINCT ON (LOWER(customer_email))
        LOWER(customer_email) AS email,
        created_at AS sub_created_at
      FROM auto_renews
      WHERE plan_category = 'SKY_TING_TV' AND customer_email IS NOT NULL
      ORDER BY LOWER(customer_email), id DESC
    ),
    cycles AS (
      SELECT
        c.email,
        b1.billing_date AS last_cycle_end,
        -- Window selection by cycle cadence
        CASE
          WHEN b2.billing_date IS NOT NULL
               AND (b1.billing_date - b2.billing_date) BETWEEN 21 AND 90
            THEN b2.billing_date
          WHEN b2.billing_date IS NOT NULL
               AND (b1.billing_date - b2.billing_date) > 90
            THEN (b1.billing_date - INTERVAL '28 days')::date
          WHEN b2.billing_date IS NULL AND b1.billing_date IS NOT NULL
            THEN GREATEST(s.sub_created_at, (b1.billing_date - INTERVAL '28 days')::date)
          ELSE NULL
        END AS last_cycle_start,
        -- Prior cycle: same logic shifted one renewal back
        CASE
          WHEN b3.billing_date IS NOT NULL
               AND b2.billing_date IS NOT NULL
               AND (b2.billing_date - b3.billing_date) BETWEEN 21 AND 90
            THEN b3.billing_date
          WHEN b2.billing_date IS NOT NULL
               AND (
                 b3.billing_date IS NULL
                 OR (b2.billing_date - b3.billing_date) > 90
               )
            THEN (b2.billing_date - INTERVAL '28 days')::date
          ELSE NULL
        END AS prior_cycle_start,
        b2.billing_date AS prior_cycle_end
      FROM cohort c
      LEFT JOIN billings b1 ON b1.email = c.email AND b1.rn = 1
      LEFT JOIN billings b2 ON b2.email = c.email AND b2.rn = 2
      LEFT JOIN billings b3 ON b3.email = c.email AND b3.rn = 3
      LEFT JOIN sub_anchor s ON s.email = c.email
      WHERE b1.billing_date IS NOT NULL
    ),
    qualified_cycles AS (
      -- Drop members whose last window is missing (anomalous <21d natural cycle
      -- with no usable fallback) or shorter than 21 days.
      SELECT * FROM cycles
      WHERE last_cycle_start IS NOT NULL
        AND (last_cycle_end - last_cycle_start) >= 21
    )
    SELECT
      cy.email AS member_email,
      cy.last_cycle_start::text AS last_cycle_start,
      cy.last_cycle_end::text AS last_cycle_end,
      cy.prior_cycle_start::text AS prior_cycle_start,
      cy.prior_cycle_end::text AS prior_cycle_end,
      COALESCE((
        SELECT COUNT(*)
        FROM registrations r
        WHERE LOWER(r.email) = cy.email
          AND r.attended_at >= cy.last_cycle_start
          AND r.attended_at < cy.last_cycle_end
          AND r.state IN ('redeemed', 'confirmed')
          AND r.pass ILIKE '%TV%'
      ), 0)::int AS last_visits,
      CASE
        WHEN cy.prior_cycle_start IS NOT NULL AND cy.prior_cycle_end IS NOT NULL THEN
          COALESCE((
            SELECT COUNT(*)
            FROM registrations r
            WHERE LOWER(r.email) = cy.email
              AND r.attended_at >= cy.prior_cycle_start
              AND r.attended_at < cy.prior_cycle_end
              AND r.state IN ('redeemed', 'confirmed')
              AND r.pass ILIKE '%TV%'
          ), 0)::int
        ELSE NULL
      END AS prior_visits
    FROM qualified_cycles cy
  `, [emailList]);

  return rows.map((r: Record<string, unknown>) => {
    const lastVisits = Number(r.last_visits ?? 0);
    const priorVisitsRaw = r.prior_visits;
    const priorVisits = priorVisitsRaw === null || priorVisitsRaw === undefined
      ? null
      : Number(priorVisitsRaw);
    return {
      member_email: r.member_email as string,
      segment: "tv" as const,
      last_cycle_start: r.last_cycle_start as string,
      last_cycle_end: r.last_cycle_end as string,
      total_visits: lastVisits,
      tier: assignTier("tv", lastVisits),
      prior_cycle_start: (r.prior_cycle_start as string | null) ?? null,
      prior_cycle_end: (r.prior_cycle_end as string | null) ?? null,
      prior_visits: priorVisits,
      prior_tier: priorVisits === null ? null : assignTier("tv", priorVisits),
    };
  });
}

/**
 * Get all TV page data — cycle-anchored distribution + cohort metadata.
 * No movement section yet (annual subs make a two-cycle comparison weird).
 */
export async function getTvPageData(periodWeeks = 4): Promise<TvPageData> {
  const pool = getPool();
  const periodDays = periodWeeks * 7;

  const { stableEmails, cohort } = await getStableTvCohort(pool);
  const cycleTiers = await getTvCycleTiers(pool, stableEmails);

  const partialCycle = stableEmails.size - cycleTiers.length;
  const enrichedCohort: TvCohortInfo = {
    stable_count: cycleTiers.length,
    excluded: { ...cohort.excluded, partial_cycle: partialCycle },
  };

  const total = cycleTiers.length;
  const tierCounts: Record<string, number> = {};
  const priorTierCounts: Record<string, number> = {};
  for (const r of cycleTiers) {
    tierCounts[r.tier] = (tierCounts[r.tier] || 0) + 1;
    if (r.prior_tier) {
      priorTierCounts[r.prior_tier] = (priorTierCounts[r.prior_tier] || 0) + 1;
    }
  }
  const current: Record<string, TvBandData> = {};
  const tiers: { tier: string; count: number; pct: number; priorCount: number }[] = [];
  for (const band of TV_TIER_ORDER) {
    const count = tierCounts[band] || 0;
    const priorCount = priorTierCounts[band] || 0;
    const pct = total > 0 ? Math.round((count / total) * 1000) / 10 : 0;
    current[band] = { count, pct, priorCount };
    tiers.push({ tier: band, count, pct, priorCount });
  }

  // ── Movement (vs prior cycle) ──
  // Same bucket structure as Sky3 — boundary crossings + within-zone moves.
  // Members without a prior cycle (only one completed billing) are excluded.
  const buckets: Record<string, Record<string, number>> = {
    boundary_into_success: {},
    boundary_into_risk: {},
    within_risk_improving: {},
    within_risk_declining: {},
    within_success_improving: {},
    within_success_declining: {},
  };
  let stableCount = 0;
  let movementCohortSize = 0;

  for (const r of cycleTiers) {
    const curBand = r.tier;
    const priBand = r.prior_tier;
    if (priBand === null) continue;
    movementCohortSize++;

    if (curBand === priBand) {
      stableCount++;
      continue;
    }

    const priInRisk = TV_RISK_BANDS.includes(priBand);
    const curInRisk = TV_RISK_BANDS.includes(curBand);
    const priInSuccess = TV_SUCCESS_BANDS.includes(priBand);
    const curInSuccess = TV_SUCCESS_BANDS.includes(curBand);
    const curIdx = TV_TIER_ORDER.indexOf(curBand);
    const priIdx = TV_TIER_ORDER.indexOf(priBand);
    const key = `${priBand}|${curBand}`;

    if (priInRisk && curInSuccess) {
      buckets.boundary_into_success[key] = (buckets.boundary_into_success[key] || 0) + 1;
    } else if (priInSuccess && curInRisk) {
      buckets.boundary_into_risk[key] = (buckets.boundary_into_risk[key] || 0) + 1;
    } else if (priInRisk && curInRisk) {
      if (curIdx > priIdx) buckets.within_risk_improving[key] = (buckets.within_risk_improving[key] || 0) + 1;
      else buckets.within_risk_declining[key] = (buckets.within_risk_declining[key] || 0) + 1;
    } else if (priInSuccess && curInSuccess) {
      if (curIdx > priIdx) buckets.within_success_improving[key] = (buckets.within_success_improving[key] || 0) + 1;
      else buckets.within_success_declining[key] = (buckets.within_success_declining[key] || 0) + 1;
    }
  }

  const toTransitions = (map: Record<string, number>): TvTransition[] =>
    Object.entries(map)
      .map(([key, count]) => {
        const [from, to] = key.split("|");
        return { from, to, count };
      })
      .sort((a, b) => b.count - a.count);

  const sumCounts = (map: Record<string, number>) => Object.values(map).reduce((s, c) => s + c, 0);

  const movement: TvMovementResponse = {
    period_days: periodWeeks * 7,
    boundary_crossings: {
      into_success: { count: sumCounts(buckets.boundary_into_success), transitions: toTransitions(buckets.boundary_into_success) },
      into_risk: { count: sumCounts(buckets.boundary_into_risk), transitions: toTransitions(buckets.boundary_into_risk) },
    },
    within_risk: {
      improving: { count: sumCounts(buckets.within_risk_improving), transitions: toTransitions(buckets.within_risk_improving) },
      declining: { count: sumCounts(buckets.within_risk_declining), transitions: toTransitions(buckets.within_risk_declining) },
    },
    within_success: {
      improving: { count: sumCounts(buckets.within_success_improving), transitions: toTransitions(buckets.within_success_improving) },
      declining: { count: sumCounts(buckets.within_success_declining), transitions: toTransitions(buckets.within_success_declining) },
    },
    stable: { count: stableCount },
    cohort_size: movementCohortSize,
  };

  return {
    distribution: { periodDays, cohort: enrichedCohort, current, total, tiers },
    movement,
  };
}

/**
 * TV movement members for the boundary/all-movement slide-outs.
 * Mirror of getSky3MovementMembers.
 */
export async function getTvMovementMembers(params: {
  group: MovementGroup;
  from?: string;
  to?: string;
  fieldsOnly?: "email";
  page?: number;
  perPage?: number;
}): Promise<{
  members: { name: string; email: string; prior_band: string; current_band: string; prior_visits: number; current_visits: number }[];
  total: number;
  page: number;
}> {
  const pool = getPool();
  const { group, from, to, fieldsOnly, page = 1, perPage = 25 } = params;

  const { stableEmails } = await getStableTvCohort(pool);
  const cycleTiers = await getTvCycleTiers(pool, stableEmails);

  const matched: { email: string; priorBand: string; currentBand: string; priorVisits: number; currentVisits: number }[] = [];
  for (const r of cycleTiers) {
    if (r.prior_tier === null || r.prior_visits === null) continue;
    const cur = { tier: r.tier, visits: r.total_visits };
    const pri = { tier: r.prior_tier, visits: r.prior_visits };
    if (cur.tier === pri.tier) continue;

    const priInRisk = TV_RISK_BANDS.includes(pri.tier);
    const curInRisk = TV_RISK_BANDS.includes(cur.tier);
    const priInSuccess = TV_SUCCESS_BANDS.includes(pri.tier);
    const curInSuccess = TV_SUCCESS_BANDS.includes(cur.tier);
    const curIdx = TV_TIER_ORDER.indexOf(cur.tier);
    const priIdx = TV_TIER_ORDER.indexOf(pri.tier);

    let memberGroup: MovementGroup | null = null;
    if (priInRisk && curInSuccess) memberGroup = "boundary_into_success";
    else if (priInSuccess && curInRisk) memberGroup = "boundary_into_risk";
    else if (priInRisk && curInRisk && curIdx > priIdx) memberGroup = "within_risk_improving";
    else if (priInRisk && curInRisk && curIdx < priIdx) memberGroup = "within_risk_declining";
    else if (priInSuccess && curInSuccess && curIdx > priIdx) memberGroup = "within_success_improving";
    else if (priInSuccess && curInSuccess && curIdx < priIdx) memberGroup = "within_success_declining";

    if (memberGroup !== group) continue;
    if (from && pri.tier !== from) continue;
    if (to && cur.tier !== to) continue;

    matched.push({ email: r.member_email, priorBand: pri.tier, currentBand: cur.tier, priorVisits: pri.visits, currentVisits: cur.visits });
  }

  const total = matched.length;

  if (fieldsOnly === "email") {
    return {
      members: matched.map(m => ({ name: "", email: m.email, prior_band: m.priorBand, current_band: m.currentBand, prior_visits: m.priorVisits, current_visits: m.currentVisits })),
      total,
      page: 1,
    };
  }

  const offset = (page - 1) * perPage;
  const pageItems = matched.slice(offset, offset + perPage);
  if (pageItems.length === 0) return { members: [], total, page };

  const emails = pageItems.map(m => m.email);
  const { rows: nameRows } = await pool.query(`
    SELECT DISTINCT ON (LOWER(customer_email))
      LOWER(customer_email) AS email,
      customer_name AS name
    FROM auto_renews
    WHERE LOWER(customer_email) = ANY($1)
    ORDER BY LOWER(customer_email), id DESC
  `, [emails]);
  const nameMap = new Map<string, string>();
  for (const nr of nameRows) nameMap.set(nr.email as string, nr.name as string);

  return {
    members: pageItems.map(m => ({
      name: nameMap.get(m.email) || m.email,
      email: m.email,
      prior_band: m.priorBand,
      current_band: m.currentBand,
      prior_visits: m.priorVisits,
      current_visits: m.currentVisits,
    })),
    total,
    page,
  };
}

/**
 * TV members in a specific band, used by the band-detail slide-out.
 * Same cycle-anchored cohort as the bars.
 */
export async function getTvMembersByBand(params: {
  band: string;
  fieldsOnly?: "email";
  page?: number;
  perPage?: number;
}): Promise<{
  members: { name: string; email: string }[];
  total: number;
  page: number;
}> {
  const pool = getPool();
  const { band, fieldsOnly, page = 1, perPage = 25 } = params;

  const { stableEmails } = await getStableTvCohort(pool);
  const rows = await getTvCycleTiers(pool, stableEmails);

  const bandMembers = rows.filter(r => r.tier === band);
  const total = bandMembers.length;

  const offset = (page - 1) * perPage;
  const pageEmails = bandMembers.slice(offset, offset + perPage).map(r => r.member_email);

  if (fieldsOnly === "email") {
    return {
      members: bandMembers.map(r => ({ name: "", email: r.member_email })),
      total,
      page: 1,
    };
  }

  if (pageEmails.length === 0) return { members: [], total, page };

  const { rows: nameRows } = await pool.query(`
    SELECT DISTINCT ON (LOWER(customer_email))
      LOWER(customer_email) AS email,
      customer_name AS name
    FROM auto_renews
    WHERE LOWER(customer_email) = ANY($1)
    ORDER BY LOWER(customer_email), id DESC
  `, [pageEmails]);

  const nameMap = new Map<string, string>();
  for (const nr of nameRows) nameMap.set(nr.email as string, nr.name as string);

  return {
    members: pageEmails.map(em => ({
      name: nameMap.get(em) || em,
      email: em,
    })),
    total,
    page,
  };
}

// ── Members Distribution (cycle-anchored) ───────────────────

export interface MembersCohortInfo {
  stable_count: number;
  excluded: { partial_cycle: number; paused: number; pending_cancel: number };
}

export interface MembersBandData {
  count: number;
  pct: number;
  priorCount: number;
}

export interface MembersDistributionResponse {
  periodDays: number;
  cohort: MembersCohortInfo;
  current: Record<string, MembersBandData>;
  total: number;
  tiers: { tier: string; count: number; pct: number; priorCount: number }[];
}

export interface MembersTransition {
  from: string;
  to: string;
  count: number;
}

export interface MembersMovementResponse {
  period_days: number;
  boundary_crossings: {
    into_success: { count: number; transitions: MembersTransition[] };
    into_risk: { count: number; transitions: MembersTransition[] };
  };
  within_risk: {
    improving: { count: number; transitions: MembersTransition[] };
    declining: { count: number; transitions: MembersTransition[] };
  };
  within_success: {
    improving: { count: number; transitions: MembersTransition[] };
    declining: { count: number; transitions: MembersTransition[] };
  };
  stable: { count: number };
  cohort_size: number;
}

export interface MembersPageData {
  distribution: MembersDistributionResponse;
  movement: MembersMovementResponse;
}

const MEMBERS_RISK_BANDS = ["dormant", "low"];
const MEMBERS_SUCCESS_BANDS = ["target", "strong", "power_user"];

/**
 * Active Members eligible for usage measurement, excluding paused and
 * pending-cancel. Cycle-eligibility is enforced downstream in
 * `getMembersCycleTiers`.
 */
async function getStableMembersCohort(
  pool: import("pg").Pool
): Promise<{ stableEmails: Set<string>; cohort: MembersCohortInfo }> {
  const { rows: activeRows } = await pool.query(`
    SELECT DISTINCT ON (LOWER(a.customer_email))
      LOWER(a.customer_email) AS email, a.plan_state
    FROM auto_renews a
    WHERE a.plan_state IN (${ACTIVE_STATES_SQL})
      AND a.plan_category = 'MEMBER'
      AND a.customer_email IS NOT NULL
      AND (a.canceled_at IS NULL OR a.canceled_at::date > CURRENT_DATE)
    ORDER BY LOWER(a.customer_email), a.id DESC
  `);

  const pausedEmails = new Set<string>();
  const pendingCancelEmails = new Set<string>();
  const allActiveEmails = new Set<string>();
  for (const r of activeRows) {
    const email = r.email as string;
    allActiveEmails.add(email);
    if (r.plan_state === "Paused") pausedEmails.add(email);
    if (r.plan_state === "Pending Cancel") pendingCancelEmails.add(email);
  }

  const stableEmails = new Set<string>();
  for (const email of allActiveEmails) {
    if (!pausedEmails.has(email) && !pendingCancelEmails.has(email)) {
      stableEmails.add(email);
    }
  }

  return {
    stableEmails,
    cohort: {
      stable_count: stableEmails.size,
      excluded: {
        partial_cycle: 0,
        paused: pausedEmails.size,
        pending_cancel: pendingCancelEmails.size,
      },
    },
  };
}

/**
 * Resolve each Member's last completed billing cycle and the cycle before it,
 * then count in-studio visits in each window.
 *
 * Joins on `auto_renews.union_pass_id ↔ orders.subscription_pass_id` (the
 * canonical Union subscription identifier) instead of `revenue_category`
 * strings — robust to the same trailing-whitespace / Uncategorized variants
 * that affect TV.
 *
 * Members are nearly all monthly billed (~79% of the cohort has a 21-45d
 * cycle, <1% are annual), so the same adaptive-window logic from TV catches
 * the few annual edge cases without special-casing.
 *
 * Visits exclude TV-pass registrations (`pass NOT ILIKE '%TV%'`) — the chart
 * measures in-studio class consumption, not TV streaming.
 */
interface MembersCycleTierRow {
  member_email: string;
  segment: "members";
  last_cycle_start: string;
  last_cycle_end: string;
  total_visits: number;
  tier: string;
  prior_cycle_start: string | null;
  prior_cycle_end: string | null;
  prior_visits: number | null;
  prior_tier: string | null;
}

async function getMembersCycleTiers(
  pool: import("pg").Pool,
  emailSet: Set<string>
): Promise<MembersCycleTierRow[]> {
  if (emailSet.size === 0) return [];
  const emailList = Array.from(emailSet);

  const { rows } = await pool.query(`
    WITH cohort AS (SELECT DISTINCT UNNEST($1::text[]) AS email),
    member_pass_ids AS (
      SELECT DISTINCT LOWER(a.customer_email) AS email, a.union_pass_id
      FROM auto_renews a
      JOIN cohort c ON LOWER(a.customer_email) = c.email
      WHERE a.plan_category = 'MEMBER'
        AND a.union_pass_id IS NOT NULL AND a.union_pass_id <> ''
    ),
    billings AS (
      SELECT m.email, o.created_at AS billing_date,
        ROW_NUMBER() OVER (
          PARTITION BY m.email
          ORDER BY o.created_at DESC, o.id DESC
        ) AS rn
      FROM member_pass_ids m
      JOIN orders o ON o.subscription_pass_id = m.union_pass_id
      WHERE o.total > 0
    ),
    sub_anchor AS (
      SELECT DISTINCT ON (LOWER(customer_email))
        LOWER(customer_email) AS email,
        created_at AS sub_created_at
      FROM auto_renews
      WHERE plan_category = 'MEMBER' AND customer_email IS NOT NULL
      ORDER BY LOWER(customer_email), id DESC
    ),
    cycles AS (
      SELECT
        c.email,
        b1.billing_date AS last_cycle_end,
        CASE
          WHEN b2.billing_date IS NOT NULL
               AND (b1.billing_date - b2.billing_date) BETWEEN 21 AND 90
            THEN b2.billing_date
          WHEN b2.billing_date IS NOT NULL
               AND (b1.billing_date - b2.billing_date) > 90
            THEN (b1.billing_date - INTERVAL '28 days')::date
          WHEN b2.billing_date IS NULL AND b1.billing_date IS NOT NULL
            THEN GREATEST(s.sub_created_at, (b1.billing_date - INTERVAL '28 days')::date)
          ELSE NULL
        END AS last_cycle_start,
        CASE
          WHEN b3.billing_date IS NOT NULL
               AND b2.billing_date IS NOT NULL
               AND (b2.billing_date - b3.billing_date) BETWEEN 21 AND 90
            THEN b3.billing_date
          WHEN b2.billing_date IS NOT NULL
               AND (
                 b3.billing_date IS NULL
                 OR (b2.billing_date - b3.billing_date) > 90
               )
            THEN (b2.billing_date - INTERVAL '28 days')::date
          ELSE NULL
        END AS prior_cycle_start,
        b2.billing_date AS prior_cycle_end
      FROM cohort c
      LEFT JOIN billings b1 ON b1.email = c.email AND b1.rn = 1
      LEFT JOIN billings b2 ON b2.email = c.email AND b2.rn = 2
      LEFT JOIN billings b3 ON b3.email = c.email AND b3.rn = 3
      LEFT JOIN sub_anchor s ON s.email = c.email
      WHERE b1.billing_date IS NOT NULL
    ),
    qualified_cycles AS (
      SELECT * FROM cycles
      WHERE last_cycle_start IS NOT NULL
        AND (last_cycle_end - last_cycle_start) >= 21
    )
    SELECT
      cy.email AS member_email,
      cy.last_cycle_start::text AS last_cycle_start,
      cy.last_cycle_end::text AS last_cycle_end,
      cy.prior_cycle_start::text AS prior_cycle_start,
      cy.prior_cycle_end::text AS prior_cycle_end,
      COALESCE((
        SELECT COUNT(*)
        FROM registrations r
        WHERE LOWER(r.email) = cy.email
          AND r.attended_at >= cy.last_cycle_start
          AND r.attended_at < cy.last_cycle_end
          AND r.state IN ('redeemed', 'confirmed')
          AND (r.pass IS NULL OR r.pass NOT ILIKE '%TV%')
      ), 0)::int AS last_visits,
      CASE
        WHEN cy.prior_cycle_start IS NOT NULL AND cy.prior_cycle_end IS NOT NULL THEN
          COALESCE((
            SELECT COUNT(*)
            FROM registrations r
            WHERE LOWER(r.email) = cy.email
              AND r.attended_at >= cy.prior_cycle_start
              AND r.attended_at < cy.prior_cycle_end
              AND r.state IN ('redeemed', 'confirmed')
              AND (r.pass IS NULL OR r.pass NOT ILIKE '%TV%')
          ), 0)::int
        ELSE NULL
      END AS prior_visits
    FROM qualified_cycles cy
  `, [emailList]);

  return rows.map((r: Record<string, unknown>) => {
    const lastVisits = Number(r.last_visits ?? 0);
    const priorVisitsRaw = r.prior_visits;
    const priorVisits = priorVisitsRaw === null || priorVisitsRaw === undefined
      ? null
      : Number(priorVisitsRaw);
    return {
      member_email: r.member_email as string,
      segment: "members" as const,
      last_cycle_start: r.last_cycle_start as string,
      last_cycle_end: r.last_cycle_end as string,
      total_visits: lastVisits,
      tier: assignTier("members", lastVisits),
      prior_cycle_start: (r.prior_cycle_start as string | null) ?? null,
      prior_cycle_end: (r.prior_cycle_end as string | null) ?? null,
      prior_visits: priorVisits,
      prior_tier: priorVisits === null ? null : assignTier("members", priorVisits),
    };
  });
}

/**
 * Members page data — distribution + movement, both cycle-anchored.
 */
export async function getMembersPageData(periodWeeks = 4): Promise<MembersPageData> {
  const pool = getPool();
  const periodDays = periodWeeks * 7;

  const { stableEmails, cohort } = await getStableMembersCohort(pool);
  const cycleTiers = await getMembersCycleTiers(pool, stableEmails);

  const partialCycle = stableEmails.size - cycleTiers.length;
  const enrichedCohort: MembersCohortInfo = {
    stable_count: cycleTiers.length,
    excluded: { ...cohort.excluded, partial_cycle: partialCycle },
  };

  // ── Distribution ──
  const total = cycleTiers.length;
  const tierCounts: Record<string, number> = {};
  const priorTierCounts: Record<string, number> = {};
  for (const r of cycleTiers) {
    tierCounts[r.tier] = (tierCounts[r.tier] || 0) + 1;
    if (r.prior_tier) priorTierCounts[r.prior_tier] = (priorTierCounts[r.prior_tier] || 0) + 1;
  }
  const current: Record<string, MembersBandData> = {};
  const tiers: { tier: string; count: number; pct: number; priorCount: number }[] = [];
  for (const band of MEMBERS_TIER_ORDER) {
    const count = tierCounts[band] || 0;
    const priorCount = priorTierCounts[band] || 0;
    const pct = total > 0 ? Math.round((count / total) * 1000) / 10 : 0;
    current[band] = { count, pct, priorCount };
    tiers.push({ tier: band, count, pct, priorCount });
  }

  // ── Movement (vs prior cycle) ──
  const buckets: Record<string, Record<string, number>> = {
    boundary_into_success: {},
    boundary_into_risk: {},
    within_risk_improving: {},
    within_risk_declining: {},
    within_success_improving: {},
    within_success_declining: {},
  };
  let stableCount = 0;
  let movementCohortSize = 0;

  for (const r of cycleTiers) {
    const curBand = r.tier;
    const priBand = r.prior_tier;
    if (priBand === null) continue;
    movementCohortSize++;

    if (curBand === priBand) {
      stableCount++;
      continue;
    }

    const priInRisk = MEMBERS_RISK_BANDS.includes(priBand);
    const curInRisk = MEMBERS_RISK_BANDS.includes(curBand);
    const priInSuccess = MEMBERS_SUCCESS_BANDS.includes(priBand);
    const curInSuccess = MEMBERS_SUCCESS_BANDS.includes(curBand);
    const curIdx = MEMBERS_TIER_ORDER.indexOf(curBand);
    const priIdx = MEMBERS_TIER_ORDER.indexOf(priBand);
    const key = `${priBand}|${curBand}`;

    if (priInRisk && curInSuccess) {
      buckets.boundary_into_success[key] = (buckets.boundary_into_success[key] || 0) + 1;
    } else if (priInSuccess && curInRisk) {
      buckets.boundary_into_risk[key] = (buckets.boundary_into_risk[key] || 0) + 1;
    } else if (priInRisk && curInRisk) {
      if (curIdx > priIdx) buckets.within_risk_improving[key] = (buckets.within_risk_improving[key] || 0) + 1;
      else buckets.within_risk_declining[key] = (buckets.within_risk_declining[key] || 0) + 1;
    } else if (priInSuccess && curInSuccess) {
      if (curIdx > priIdx) buckets.within_success_improving[key] = (buckets.within_success_improving[key] || 0) + 1;
      else buckets.within_success_declining[key] = (buckets.within_success_declining[key] || 0) + 1;
    }
  }

  const toTransitions = (map: Record<string, number>): MembersTransition[] =>
    Object.entries(map)
      .map(([key, count]) => {
        const [from, to] = key.split("|");
        return { from, to, count };
      })
      .sort((a, b) => b.count - a.count);

  const sumCounts = (map: Record<string, number>) => Object.values(map).reduce((s, c) => s + c, 0);

  const movement: MembersMovementResponse = {
    period_days: periodWeeks * 7,
    boundary_crossings: {
      into_success: { count: sumCounts(buckets.boundary_into_success), transitions: toTransitions(buckets.boundary_into_success) },
      into_risk: { count: sumCounts(buckets.boundary_into_risk), transitions: toTransitions(buckets.boundary_into_risk) },
    },
    within_risk: {
      improving: { count: sumCounts(buckets.within_risk_improving), transitions: toTransitions(buckets.within_risk_improving) },
      declining: { count: sumCounts(buckets.within_risk_declining), transitions: toTransitions(buckets.within_risk_declining) },
    },
    within_success: {
      improving: { count: sumCounts(buckets.within_success_improving), transitions: toTransitions(buckets.within_success_improving) },
      declining: { count: sumCounts(buckets.within_success_declining), transitions: toTransitions(buckets.within_success_declining) },
    },
    stable: { count: stableCount },
    cohort_size: movementCohortSize,
  };

  return {
    distribution: { periodDays, cohort: enrichedCohort, current, total, tiers },
    movement,
  };
}

/**
 * Members in a specific band, used by the band-detail slide-out.
 */
export async function getMembersByBand(params: {
  band: string;
  fieldsOnly?: "email";
  page?: number;
  perPage?: number;
}): Promise<{
  members: { name: string; email: string }[];
  total: number;
  page: number;
}> {
  const pool = getPool();
  const { band, fieldsOnly, page = 1, perPage = 25 } = params;

  const { stableEmails } = await getStableMembersCohort(pool);
  const rows = await getMembersCycleTiers(pool, stableEmails);

  const bandMembers = rows.filter(r => r.tier === band);
  const total = bandMembers.length;

  const offset = (page - 1) * perPage;
  const pageEmails = bandMembers.slice(offset, offset + perPage).map(r => r.member_email);

  if (fieldsOnly === "email") {
    return {
      members: bandMembers.map(r => ({ name: "", email: r.member_email })),
      total,
      page: 1,
    };
  }

  if (pageEmails.length === 0) return { members: [], total, page };

  const { rows: nameRows } = await pool.query(`
    SELECT DISTINCT ON (LOWER(customer_email))
      LOWER(customer_email) AS email,
      customer_name AS name
    FROM auto_renews
    WHERE LOWER(customer_email) = ANY($1)
    ORDER BY LOWER(customer_email), id DESC
  `, [pageEmails]);

  const nameMap = new Map<string, string>();
  for (const nr of nameRows) nameMap.set(nr.email as string, nr.name as string);

  return {
    members: pageEmails.map(em => ({
      name: nameMap.get(em) || em,
      email: em,
    })),
    total,
    page,
  };
}

/**
 * Members movement-detail rows for the boundary/all-movement slide-outs.
 */
export async function getMembersMovementMembers(params: {
  group: MovementGroup;
  from?: string;
  to?: string;
  fieldsOnly?: "email";
  page?: number;
  perPage?: number;
}): Promise<{
  members: { name: string; email: string; prior_band: string; current_band: string; prior_visits: number; current_visits: number }[];
  total: number;
  page: number;
}> {
  const pool = getPool();
  const { group, from, to, fieldsOnly, page = 1, perPage = 25 } = params;

  const { stableEmails } = await getStableMembersCohort(pool);
  const cycleTiers = await getMembersCycleTiers(pool, stableEmails);

  const matched: { email: string; priorBand: string; currentBand: string; priorVisits: number; currentVisits: number }[] = [];
  for (const r of cycleTiers) {
    if (r.prior_tier === null || r.prior_visits === null) continue;
    const cur = { tier: r.tier, visits: r.total_visits };
    const pri = { tier: r.prior_tier, visits: r.prior_visits };
    if (cur.tier === pri.tier) continue;

    const priInRisk = MEMBERS_RISK_BANDS.includes(pri.tier);
    const curInRisk = MEMBERS_RISK_BANDS.includes(cur.tier);
    const priInSuccess = MEMBERS_SUCCESS_BANDS.includes(pri.tier);
    const curInSuccess = MEMBERS_SUCCESS_BANDS.includes(cur.tier);
    const curIdx = MEMBERS_TIER_ORDER.indexOf(cur.tier);
    const priIdx = MEMBERS_TIER_ORDER.indexOf(pri.tier);

    let memberGroup: MovementGroup | null = null;
    if (priInRisk && curInSuccess) memberGroup = "boundary_into_success";
    else if (priInSuccess && curInRisk) memberGroup = "boundary_into_risk";
    else if (priInRisk && curInRisk && curIdx > priIdx) memberGroup = "within_risk_improving";
    else if (priInRisk && curInRisk && curIdx < priIdx) memberGroup = "within_risk_declining";
    else if (priInSuccess && curInSuccess && curIdx > priIdx) memberGroup = "within_success_improving";
    else if (priInSuccess && curInSuccess && curIdx < priIdx) memberGroup = "within_success_declining";

    if (memberGroup !== group) continue;
    if (from && pri.tier !== from) continue;
    if (to && cur.tier !== to) continue;

    matched.push({ email: r.member_email, priorBand: pri.tier, currentBand: cur.tier, priorVisits: pri.visits, currentVisits: cur.visits });
  }

  const total = matched.length;

  if (fieldsOnly === "email") {
    return {
      members: matched.map(m => ({ name: "", email: m.email, prior_band: m.priorBand, current_band: m.currentBand, prior_visits: m.priorVisits, current_visits: m.currentVisits })),
      total,
      page: 1,
    };
  }

  const offset = (page - 1) * perPage;
  const pageItems = matched.slice(offset, offset + perPage);
  if (pageItems.length === 0) return { members: [], total, page };

  const emails = pageItems.map(m => m.email);
  const { rows: nameRows } = await pool.query(`
    SELECT DISTINCT ON (LOWER(customer_email))
      LOWER(customer_email) AS email,
      customer_name AS name
    FROM auto_renews
    WHERE LOWER(customer_email) = ANY($1)
    ORDER BY LOWER(customer_email), id DESC
  `, [emails]);
  const nameMap = new Map<string, string>();
  for (const nr of nameRows) nameMap.set(nr.email as string, nr.name as string);

  return {
    members: pageItems.map(m => ({
      name: nameMap.get(m.email) || m.email,
      email: m.email,
      prior_band: m.priorBand,
      current_band: m.currentBand,
      prior_visits: m.priorVisits,
      current_visits: m.currentVisits,
    })),
    total,
    page,
  };
}

// ─── Intro Weeks (2 WEEK INTRO cohort usage) ───────────────────

const INTRO_2_WEEK_PASS = "2 WEEK INTRO";
const INTRO_2_WEEK_LAUNCH_DATE = "2026-04-06";
const INTRO_BUCKET_COUNT = 8; // 0,1,2,3,4,5,6,7+

export async function getIntroWeeksPageData(): Promise<{
  cohorts: {
    cohortWeekStart: string;
    cohortSize: number;
    isInProgress: boolean;
    bucketCounts: number[];
    bucketPcts: number[];
  }[];
  totals: { totalBuyers: number; avgVisits: number; pctZeroVisit: number };
}> {
  const pool = getPool();
  const { rows } = await pool.query<{
    cohort_week_start: Date | string;
    bucket: number;
    n: number;
  }>(
    `
    WITH first_purchase AS (
      SELECT DISTINCT ON (LOWER(email))
        LOWER(email) AS email,
        created_at::date AS purchase_date
      FROM orders
      WHERE order_type = $1
        AND email IS NOT NULL
        AND email <> ''
        AND created_at >= $2::date
      ORDER BY LOWER(email), created_at ASC
    ),
    visits AS (
      SELECT
        fp.email,
        fp.purchase_date,
        COUNT(r.id)::int AS visit_count
      FROM first_purchase fp
      LEFT JOIN registrations r
        ON LOWER(r.email) = fp.email
       AND r.pass = $1
       AND r.state IN ('redeemed', 'confirmed')
       AND r.attended_at IS NOT NULL
       AND r.attended_at >= fp.purchase_date
       AND r.attended_at <= fp.purchase_date + INTERVAL '14 days'
      GROUP BY fp.email, fp.purchase_date
    )
    SELECT
      DATE_TRUNC('week', purchase_date)::date AS cohort_week_start,
      LEAST(visit_count, 7) AS bucket,
      COUNT(*)::int AS n
    FROM visits
    GROUP BY 1, 2
    ORDER BY 1, 2
    `,
    [INTRO_2_WEEK_PASS, INTRO_2_WEEK_LAUNCH_DATE]
  );

  const today = new Date();
  today.setUTCHours(0, 0, 0, 0);

  const byWeek = new Map<string, {
    cohortWeekStart: string;
    bucketCounts: number[];
    visitsSum: number;
    cohortSize: number;
  }>();

  for (const r of rows) {
    const weekKey = (r.cohort_week_start instanceof Date
      ? r.cohort_week_start.toISOString().slice(0, 10)
      : String(r.cohort_week_start).slice(0, 10));
    const bucket = Number(r.bucket);
    const n = Number(r.n);
    if (!byWeek.has(weekKey)) {
      byWeek.set(weekKey, {
        cohortWeekStart: weekKey,
        bucketCounts: new Array(INTRO_BUCKET_COUNT).fill(0),
        visitsSum: 0,
        cohortSize: 0,
      });
    }
    const row = byWeek.get(weekKey)!;
    row.bucketCounts[bucket] += n;
    // Approximate visit sum: bucket value * n (treat 7 as 7 floor — slightly understates power users, fine for avg)
    row.visitsSum += bucket * n;
    row.cohortSize += n;
  }

  const cohorts = Array.from(byWeek.values())
    .sort((a, b) => a.cohortWeekStart.localeCompare(b.cohortWeekStart))
    .map(row => {
      // A week's cohort window closes 14 days after the LAST possible purchase day
      // in that ISO week (Sunday = weekStart + 6d), i.e. weekStart + 20 days.
      const weekStart = new Date(row.cohortWeekStart + "T00:00:00Z");
      const closedAt = new Date(weekStart.getTime() + 20 * 24 * 60 * 60 * 1000);
      const isInProgress = today.getTime() <= closedAt.getTime();
      const total = row.cohortSize || 1;
      const bucketPcts = row.bucketCounts.map(c => (c / total) * 100);
      return {
        cohortWeekStart: row.cohortWeekStart,
        cohortSize: row.cohortSize,
        isInProgress,
        bucketCounts: row.bucketCounts,
        bucketPcts,
      };
    });

  // Totals across CLOSED cohorts only
  const closed = cohorts.filter(c => !c.isInProgress);
  const totalBuyers = closed.reduce((s, c) => s + c.cohortSize, 0);
  const totalVisits = closed.reduce((s, c) => {
    let visits = 0;
    for (let b = 0; b < c.bucketCounts.length; b++) visits += b * c.bucketCounts[b];
    return s + visits;
  }, 0);
  const totalZero = closed.reduce((s, c) => s + (c.bucketCounts[0] || 0), 0);
  const avgVisits = totalBuyers > 0 ? totalVisits / totalBuyers : 0;
  const pctZeroVisit = totalBuyers > 0 ? (totalZero / totalBuyers) * 100 : 0;

  return {
    cohorts,
    totals: { totalBuyers, avgVisits, pctZeroVisit },
  };
}

// ── Usage Flow (billing-cycle transition matrix for Sankey) ──────────
//
// Reuses each segment's stable cohort + billing-cycle tier functions (the exact
// same logic behind "Where Members Are Now"), then builds a prior-cycle → last-
// cycle transition matrix. This answers the bidirectional question that net
// counts can't: how many members moved INTO the Active band vs OUT of it.

const FLOW_META: Record<Segment, { active: string; labels: Record<string, [string, string]> }> = {
  members: {
    active: "strong",
    labels: {
      dormant: ["Not using", "0"], low: ["Barely using", "1–2"],
      target: ["Getting there", "3–4"], strong: ["Active", "5–8"], power_user: ["Engaged", "9+"],
    },
  },
  sky3: {
    active: "full_use",
    labels: {
      not_using: ["Not using", "0"], barely_using: ["Barely using", "1"],
      getting_there: ["Getting there", "2"], full_use: ["Active", "3"], wants_more: ["Engaged", "4+"],
    },
  },
  tv: {
    active: "active",
    labels: {
      inactive: ["Not using", "0"], light: ["Barely using", "1–2"],
      active: ["Active", "3–7"], engaged: ["Engaged", "8+"],
    },
  },
};

export interface UsageFlowBand {
  key: string; name: string; range: string; goal: boolean;
  prior: number; current: number; movedIn: number; movedOut: number; stayed: number; entered: number; net: number;
}

export interface UsageFlowResponse {
  segment: Segment;
  bands: UsageFlowBand[];
  flows: { from: string; to: string; count: number }[];
  activeKey: string;
  intoActive: number;
  outOfActive: number;
  activeNet: number;
  cohortMeasured: number;
  withBaseline: number;
  entered: number;
}

/**
 * Billing-cycle transition matrix for one segment (prior cycle → last cycle),
 * on the same stable cohort the dashboard distributions use.
 */
export async function getUsageFlow(segment: Segment, periodWeeks = 4): Promise<UsageFlowResponse> {
  const pool = getPool();

  let rows: { tier: string; prior_tier: string | null }[] = [];
  if (segment === "sky3") {
    const periodStart = weeksAgo(periodWeeks);
    const { stableEmails } = await getStableSky3Cohort(pool, periodStart, periodWeeks);
    rows = await getSky3CycleTiers(pool, stableEmails);
  } else if (segment === "tv") {
    const { stableEmails } = await getStableTvCohort(pool);
    rows = await getTvCycleTiers(pool, stableEmails);
  } else {
    const { stableEmails } = await getStableMembersCohort(pool);
    rows = await getMembersCycleTiers(pool, stableEmails);
  }

  const order = getTierOrder(segment);
  const meta = FLOW_META[segment];

  const current: Record<string, number> = {};
  const prior: Record<string, number> = {};
  const stayed: Record<string, number> = {};
  const enteredByBand: Record<string, number> = {};
  const flowMap: Record<string, number> = {};
  let withBaseline = 0;
  let entered = 0;

  for (const r of rows) {
    current[r.tier] = (current[r.tier] || 0) + 1;
    if (r.prior_tier == null) {
      entered++;
      enteredByBand[r.tier] = (enteredByBand[r.tier] || 0) + 1;
      continue;
    }
    withBaseline++;
    prior[r.prior_tier] = (prior[r.prior_tier] || 0) + 1;
    if (r.prior_tier === r.tier) {
      stayed[r.tier] = (stayed[r.tier] || 0) + 1;
    } else {
      const k = `${r.prior_tier}|${r.tier}`;
      flowMap[k] = (flowMap[k] || 0) + 1;
    }
  }

  const flows = Object.entries(flowMap)
    .map(([k, count]) => { const [from, to] = k.split("|"); return { from, to, count }; })
    .sort((a, b) => b.count - a.count);

  const bands: UsageFlowBand[] = order.map((key) => {
    const movedIn = flows.filter((f) => f.to === key).reduce((s, f) => s + f.count, 0);
    const movedOut = flows.filter((f) => f.from === key).reduce((s, f) => s + f.count, 0);
    const [name, range] = meta.labels[key] || [key, ""];
    return {
      key, name, range, goal: key === meta.active,
      prior: prior[key] || 0, current: current[key] || 0,
      movedIn, movedOut, stayed: stayed[key] || 0, entered: enteredByBand[key] || 0,
      net: (current[key] || 0) - (prior[key] || 0),
    };
  });

  const activeKey = meta.active;
  const intoActive = flows.filter((f) => f.to === activeKey).reduce((s, f) => s + f.count, 0);
  const outOfActive = flows.filter((f) => f.from === activeKey).reduce((s, f) => s + f.count, 0);

  return {
    segment, bands, flows, activeKey,
    intoActive, outOfActive, activeNet: intoActive - outOfActive,
    cohortMeasured: rows.length, withBaseline, entered,
  };
}
