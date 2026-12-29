// Bank service league - scoring and league (stage 4b).
//
// THE ONLY PLACE where Q, C, S, D, the service score, eligibility and the
// league are computed (section 9). Flink stores facts only; Superset, the
// chat (MCP) and every evidence script read these views, so there is one
// formula and it cannot drift.
//
//   level points     missing 0, partial 12.5, complete 25  (4 items -> 0..100)
//   C                (customer_rating - 1) / 4 * 100
//   S                t <= T -> 100, T < t <= 1.5T -> 50, t > 1.5T -> 0;
//                    t = opened_at .. first_response_at, T from the case pack;
//                    a missing or negative t is a data error (no score)
//   service_score    0.40 Q + 0.25 C + 0.20 S + 0.15 D
//   counted          rank 1 service of (team, case) + closed + active approved
//                    evaluation that points at the CURRENT closure
//   league_score     SUM(counted case scores) / 20 cases   (missing case = 0)
//   completion_rate  counted cases / 20
//   ranking          league_score desc, counted cases desc, Q total desc;
//                    a full tie shares the place (RANK)
//
// Exact decimals throughout; rounding to 2 digits is a display concern only.

const NS = 'lake.bank_service';

// Policies as in league.js (model files share no code; row filters inline, see there).
const all = (group) => ({ group, member_level: { includes: '*' }, row_level: { allow_all: true } });
// The league tray is aggregate per team (no customer or representative ids),
// so every role may read it, including Superset's shared league account.
const leagueReaders = () => ['competition_admin', 'league_viewer', 'branch_manager', 'representative', 'evaluator']
  .map(all);

// No evaluation -> NULL levels -> NULL components (not 0).
const lvl = (col) => `(CASE ${col} WHEN 'complete' THEN 25.0 WHEN 'partial' THEN 12.5 WHEN 'missing' THEN 0 END)`;

// One row per service: components, score and why it is (not) counted.
const SERVICE_SCORES_SQL = `
SELECT x.*,
  CASE
    WHEN x.case_service_rank > 1 THEN 'NOT_FIRST_SERVICE_FOR_CASE'
    WHEN NOT x.is_closed AND x.reopen_count > 0 THEN 'REOPENED_NOT_CLOSED'
    WHEN NOT x.is_closed THEN 'NOT_CLOSED'
    WHEN x.evaluation_id IS NULL THEN 'NO_APPROVED_EVALUATION'
    WHEN x.approval_state = 'revoked' THEN 'APPROVAL_REVOKED'
    WHEN x.evaluation_case_id <> x.case_id THEN 'EVALUATION_CASE_MISMATCH'
    WHEN x.version_submitted_id IS NULL THEN 'APPROVED_VERSION_NOT_SUBMITTED'
    WHEN x.approved_service_version <> x.closure_version
      OR x.approved_closure_event_id <> x.closure_event_id
      OR x.evaluated_service_version <> x.closure_version THEN 'EVALUATION_NOT_FOR_CURRENT_CLOSURE'
    WHEN x.s_score IS NULL THEN 'DATA_ERROR_RESPONSE_TIME'
    ELSE 'COUNTED'
  END AS score_status
FROM (
  SELECT b.*,
    ${lvl('b.q1')} + ${lvl('b.q2')} + ${lvl('b.q3')} + ${lvl('b.q4')} AS q_score,
    ${lvl('b.d1')} + ${lvl('b.d2')} + ${lvl('b.d3')} + ${lvl('b.d4')} AS d_score,
    (b.customer_rating - 1) * 25.0 AS c_score,
    CASE
      WHEN b.response_seconds IS NULL OR b.response_seconds < 0 THEN NULL
      WHEN b.response_seconds <= b.target_minutes * 60 THEN 100
      WHEN b.response_seconds <= b.target_minutes * 90 THEN 50
      ELSE 0
    END AS s_score
  FROM (
    SELECT
      s.service_id, s.team_id, s.case_id, s.branch_id, s.manager_id, s.representative_id, s.customer_id,
      s.status, s.is_closed, s.reopen_count, s.closure_event_id, s.closure_version,
      s.opened_at, s.first_response_at,
      k.\`round\` AS case_round, k.title_he AS case_title, k.first_response_target_minutes AS target_minutes,
      t.league_member,
      TIMESTAMPDIFF(SECOND, s.opened_at, s.first_response_at) AS response_seconds,
      ROW_NUMBER() OVER (PARTITION BY s.team_id, s.case_id
                         ORDER BY COALESCE(s.opened_at, '9999-12-31 00:00:00'), s.service_id) AS case_service_rank,
      e.evaluation_id, e.evaluation_version, e.approval_state, e.approved_by, e.approved_at,
      e.case_id AS evaluation_case_id, e.approved_service_version, e.approved_closure_event_id,
      v.submitted_message_id AS version_submitted_id, v.evaluated_service_version, v.data_origin,
      v.customer_rating,
      v.q_request_identification AS q1, v.q_solution_correctness AS q2,
      v.q_handling_completeness AS q3, v.q_explanation_clarity AS q4,
      v.d_request_description AS d1, v.d_actions_taken AS d2,
      v.d_handling_outcome AS d3, v.d_follow_up_or_closure AS d4
    FROM ${NS}.service_current s
    JOIN ${NS}.dim_cases k ON k.case_id = s.case_id
    JOIN ${NS}.dim_teams t ON t.team_id = s.team_id
    LEFT JOIN ${NS}.evaluation_current e ON e.service_id = s.service_id
    LEFT JOIN ${NS}.evaluation_versions v
      ON v.evaluation_id = e.evaluation_id AND v.evaluation_version = e.evaluation_version
  ) b
) x`;

const SCORED_SQL = `
SELECT y.*,
  0.40 * y.q_score + 0.25 * y.c_score + 0.20 * y.s_score + 0.15 * y.d_score AS service_score,
  CASE WHEN y.score_status = 'COUNTED'
       THEN 0.40 * y.q_score + 0.25 * y.c_score + 0.20 * y.s_score + 0.15 * y.d_score END AS final_case_score
FROM (${SERVICE_SCORES_SQL}) y`;

// League: every league team x every case (left join), so a team without
// results still appears with 0. At most one counted service per (team, case).
const TEAM_LEAGUE_SQL = `
SELECT z.*,
  z.points / z.cases_total AS league_score_value,
  z.approved_cases / z.cases_total AS completion_rate_value,
  RANK() OVER (ORDER BY z.points / z.cases_total DESC, z.approved_cases DESC, z.q_total DESC) AS league_rank
FROM (
  SELECT g.team_id, g.team_name,
    (SELECT COUNT(*) FROM ${NS}.dim_cases) AS cases_total,
    COALESCE(SUM(sc.final_case_score), 0) AS points,
    COUNT(sc.final_case_score) AS approved_cases,
    COALESCE(SUM(sc.q_score), 0) AS q_total,
    COALESCE(SUM(CASE WHEN sc.case_round = 1 THEN sc.final_case_score END), 0) AS points_round_1,
    COALESCE(SUM(CASE WHEN sc.case_round = 2 THEN sc.final_case_score END), 0) AS points_round_2,
    COUNT(CASE WHEN sc.case_round = 1 THEN sc.final_case_score END) AS approved_round_1,
    COUNT(CASE WHEN sc.case_round = 2 THEN sc.final_case_score END) AS approved_round_2
  FROM (
    SELECT t.team_id, t.team_name, k.case_id
    FROM ${NS}.dim_teams t CROSS JOIN ${NS}.dim_cases k
    WHERE t.league_member
  ) g
  LEFT JOIN (SELECT * FROM (${SCORED_SQL}) w WHERE w.score_status = 'COUNTED') sc
    ON sc.team_id = g.team_id AND sc.case_id = g.case_id
  GROUP BY g.team_id, g.team_name
) z`;

// Representatives: services they opened (rank 1 per case), counted scores,
// and how often the first response met the case target.
const REP_LEAGUE_SQL = `
SELECT r2.*,
  RANK() OVER (PARTITION BY r2.team_id ORDER BY r2.points DESC, r2.approved_cases DESC) AS rank_in_team
FROM (
  SELECT r.representative_id, r.representative_name, r.team_id, r.branch_id, r.manager_id, t.league_member,
    COALESCE(MAX(a.assigned_cases), 0) AS assigned_cases,
    COUNT(sc.service_id) AS services,
    COUNT(sc.final_case_score) AS approved_cases,
    COALESCE(SUM(sc.final_case_score), 0) AS points,
    SUM(CASE WHEN sc.s_score = 100 THEN 1 ELSE 0 END) AS on_time,
    COUNT(sc.s_score) AS with_first_response
  FROM ${NS}.dim_representatives r
  JOIN ${NS}.dim_teams t ON t.team_id = r.team_id
  LEFT JOIN (SELECT representative_id, COUNT(*) AS assigned_cases FROM ${NS}.dim_case_assignments
             GROUP BY representative_id) a ON a.representative_id = r.representative_id
  LEFT JOIN (SELECT * FROM (${SCORED_SQL}) w WHERE w.case_service_rank = 1) sc
    ON sc.representative_id = r.representative_id
  GROUP BY r.representative_id, r.representative_name, r.team_id, r.branch_id, r.manager_id, t.league_member
) r2`;

// ------------------------------------------------------------ private cubes

cube('service_scores', {
  public: false,
  sql: SCORED_SQL,
  title: 'ציון שירות',
  measures: {
    count: { type: 'count', title: 'מספר שירותים' },
    counted_count: { type: 'count', title: 'שירותים שנספרו לציון',
      filters: [{ sql: `${CUBE}.score_status = 'COUNTED'` }] },
    total_points: { type: 'sum', sql: 'final_case_score', title: 'סך נקודות מאושרות' },
    avg_final_score: { type: 'avg', sql: 'final_case_score', title: 'ציון ממוצע (שירותים שנספרו)',
      description: 'ממוצע הציון רק בשירותים שנספרו; זה אינו ציון הליגה' },
  },
  dimensions: {
    service_id: { sql: 'service_id', type: 'string', primary_key: true, public: true, title: 'מזהה שירות' },
    team_id: { sql: 'team_id', type: 'string', title: 'מזהה קבוצה' },
    league_member: { sql: 'league_member', type: 'boolean', title: 'משתתפת בליגה' },
    case_id: { sql: 'case_id', type: 'string', title: 'מזהה מקרה' },
    case_title: { sql: 'case_title', type: 'string', title: 'כותרת המקרה' },
    case_round: { sql: 'case_round', type: 'number', title: 'סבב' },
    branch_id: { sql: 'branch_id', type: 'string', title: 'מזהה סניף' },
    representative_id: { sql: 'representative_id', type: 'string', title: 'מזהה נציג' },
    status: { sql: 'status', type: 'string', title: 'סטטוס השירות' },
    case_service_rank: { sql: 'case_service_rank', type: 'number', title: 'מיקום השירות במקרה',
      description: '1 = השירות הראשון של הקבוצה למקרה, היחיד שזכאי לניקוד' },
    closure_event_id: { sql: 'closure_event_id', type: 'string', title: 'אירוע הסגירה הנוכחי' },
    closure_version: { sql: 'closure_version', type: 'number', title: 'גרסת הסגירה הנוכחית' },
    evaluation_id: { sql: 'evaluation_id', type: 'string', title: 'מזהה הערכה' },
    evaluation_version: { sql: 'evaluation_version', type: 'number', title: 'גרסת ההערכה המאושרת' },
    approval_state: { sql: 'approval_state', type: 'string', title: 'מצב אישור' },
    approved_by: { sql: 'approved_by', type: 'string', title: 'מאשר' },
    approved_closure_event_id: { sql: 'approved_closure_event_id', type: 'string', title: 'הסגירה שהוערכה' },
    data_origin: { sql: 'data_origin', type: 'string', title: 'מקור הנתונים', description: 'demo / official' },
    customer_rating: { sql: 'customer_rating', type: 'number', title: 'דירוג לקוח (1-5)' },
    response_minutes: { sql: 'response_seconds / 60.0', type: 'number', title: 'זמן לתגובה ראשונה (דקות)' },
    target_minutes: { sql: 'target_minutes', type: 'number', title: 'יעד תגובה (דקות)' },
    q_score: { sql: 'q_score', type: 'number', title: 'איכות פתרון Q' },
    c_score: { sql: 'c_score', type: 'number', title: 'שביעות רצון C' },
    s_score: { sql: 's_score', type: 'number', title: 'עמידה בזמן S' },
    d_score: { sql: 'd_score', type: 'number', title: 'איכות תיעוד D' },
    service_score: { sql: 'service_score', type: 'number', title: 'ציון השירות',
      description: '0.40Q + 0.25C + 0.20S + 0.15D, לפני בדיקת זכאות' },
    final_case_score: { sql: 'final_case_score', type: 'number', title: 'ציון סופי למקרה',
      description: 'הציון רק אם score_status = COUNTED; אחרת ריק (0 בליגה)' },
    score_status: { sql: 'score_status', type: 'string', title: 'מצב הציון',
      description: 'COUNTED או הסיבה שהציון אינו נספר' },
  },
});

cube('team_league', {
  public: false,
  sql: TEAM_LEAGUE_SQL,
  title: 'טבלת ליגה',
  measures: {
    teams: { type: 'count', title: 'מספר קבוצות' },
    league_score: { type: 'number', sql: `SUM(${CUBE}.points) / SUM(${CUBE}.cases_total)`, title: 'ציון ליגה',
      description: 'סך הנקודות המאושרות חלקי 20 המקרים; מקרה חסר = 0' },
    completion_rate: { type: 'number', sql: `SUM(${CUBE}.approved_cases) / SUM(${CUBE}.cases_total)`,
      title: 'שיעור השלמה', format: 'percent' },
    approved_cases: { type: 'sum', sql: 'approved_cases', title: 'מקרים מאושרים' },
    total_points: { type: 'sum', sql: 'points', title: 'סך נקודות' },
    q_total: { type: 'sum', sql: 'q_total', title: 'סך איכות Q (שובר שוויון)' },
    avg_completed_score: { type: 'number', sql: `SUM(${CUBE}.points) / NULLIF(SUM(${CUBE}.approved_cases), 0)`,
      title: 'ממוצע במקרים שהושלמו', description: 'מדד נוסף בלבד; אינו ציון הליגה' },
    // By round of the case pack (10 + 10 cases): what changed after round 2.
    points_round_1: { type: 'sum', sql: 'points_round_1', title: 'נקודות מסבב 1' },
    points_round_2: { type: 'sum', sql: 'points_round_2', title: 'נקודות מסבב 2' },
    approved_round_1: { type: 'sum', sql: 'approved_round_1', title: 'מקרים מאושרים בסבב 1' },
    approved_round_2: { type: 'sum', sql: 'approved_round_2', title: 'מקרים מאושרים בסבב 2' },
    league_score_round_1_only: { type: 'number', sql: `SUM(${CUBE}.points_round_1) / SUM(${CUBE}.cases_total)`,
      title: 'ציון ליגה אחרי סבב 1 בלבד', description: 'נקודות סבב 1 חלקי 20; ההפרש מציון הליגה הוא תרומת סבב 2' },
  },
  dimensions: {
    team_id: { sql: 'team_id', type: 'string', primary_key: true, public: true, title: 'מזהה קבוצה' },
    team_name: { sql: 'team_name', type: 'string', title: 'שם קבוצה' },
    league_rank: { sql: 'league_rank', type: 'number', title: 'מקום בליגה',
      description: 'ציון ליגה, אחר כך מקרים מאושרים, אחר כך סך Q; שוויון מלא חולק מקום' },
    cases_total: { sql: 'cases_total', type: 'number', title: 'מכנה (מקרים)' },
  },
});

cube('representative_league', {
  public: false,
  sql: REP_LEAGUE_SQL,
  title: 'דירוג נציגים',
  measures: {
    representatives: { type: 'count', title: 'מספר נציגים' },
    services: { type: 'sum', sql: 'services', title: 'שירותים' },
    approved_cases: { type: 'sum', sql: 'approved_cases', title: 'מקרים מאושרים' },
    total_points: { type: 'sum', sql: 'points', title: 'סך נקודות' },
    avg_score: { type: 'number', sql: `SUM(${CUBE}.points) / NULLIF(SUM(${CUBE}.approved_cases), 0)`,
      title: 'ציון ממוצע' },
    completion_rate: { type: 'number', sql: `SUM(${CUBE}.approved_cases) / NULLIF(SUM(${CUBE}.services), 0)`,
      title: 'שיעור השלמה', description: 'מקרים מאושרים מתוך השירותים שהנציג פתח' },
    on_time_rate: { type: 'number', sql: `SUM(${CUBE}.on_time) / NULLIF(SUM(${CUBE}.with_first_response), 0)`,
      title: 'עמידה ביעד', description: 'שיעור השירותים שבהם התגובה הראשונה הייתה עד היעד (S = 100)' },
  },
  dimensions: {
    representative_id: { sql: 'representative_id', type: 'string', primary_key: true, public: true,
      title: 'מזהה נציג' },
    representative_name: { sql: 'representative_name', type: 'string', title: 'שם נציג' },
    team_id: { sql: 'team_id', type: 'string', title: 'מזהה קבוצה' },
    branch_id: { sql: 'branch_id', type: 'string', title: 'מזהה סניף' },
    manager_id: { sql: 'manager_id', type: 'string', title: 'מזהה מנהל' },
    league_member: { sql: 'league_member', type: 'boolean', title: 'משתתפת בליגה' },
    assigned_cases: { sql: 'assigned_cases', type: 'number', title: 'מקרים שהוקצו' },
    rank_in_team: { sql: 'rank_in_team', type: 'number', title: 'מקום בקבוצה' },
  },
});

// -------------------------------------------------------------------- views

view('ServiceQuality', {
  title: 'איכות שירות',
  description: 'שירות אחד והערכתו המאושרת הנוכחית: Q, C, S, D, הציון, ומדוע הוא נספר או לא. '
    + 'שאלה לדוגמה: מה הציון, Q, C, S ו־D, ומה גרסת ההערכה?',
  access_policy: [
    all('competition_admin'),
    { group: 'branch_manager', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: [securityContext.team_id] },
      { member: 'branch_id', operator: 'equals', values: [securityContext.branch_id] }] } },
    { group: 'representative', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: [securityContext.team_id] },
      { member: 'representative_id', operator: 'equals', values: [securityContext.representative_id] }] } },
    { group: 'evaluator', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: securityContext.teams }] } },
  ],
  cubes: [{ join_path: service_scores, includes: [
    { name: 'count', alias: 'service_count' }, 'counted_count', 'total_points', 'avg_final_score',
    'service_id', 'team_id', 'league_member', 'case_id', 'case_title', 'case_round', 'branch_id',
    'representative_id', 'status', 'case_service_rank', 'closure_event_id', 'closure_version',
    'evaluation_id', 'evaluation_version', 'approval_state', 'approved_by', 'approved_closure_event_id',
    'data_origin', 'customer_rating', 'response_minutes', 'target_minutes',
    'q_score', 'c_score', 's_score', 'd_score', 'service_score', 'final_case_score', 'score_status'] }],
});

view('TeamLeague', {
  title: 'ליגת הקבוצות',
  description: 'קבוצה אחת בנקודת המדידה; ניקוד מצטבר מתוך כל 20 המקרים. '
    + 'שאלה לדוגמה: מי מוביל בליגה, כמה מקרים הושלמו ומה פער הנקודות?',
  access_policy: leagueReaders(),
  cubes: [{ join_path: team_league, includes: [
    'teams', 'league_score', 'completion_rate', 'approved_cases', 'total_points', 'q_total', 'avg_completed_score',
    'points_round_1', 'points_round_2', 'approved_round_1', 'approved_round_2', 'league_score_round_1_only',
    'team_id', 'team_name', 'league_rank', 'cases_total'] }],
});

view('RepresentativeLeague', {
  title: 'דירוג נציגים',
  description: 'נציג אחד: שירותים, ציון ממוצע, שיעור השלמה ועמידה ביעד. אינו מחליף את דירוג הקבוצות.',
  access_policy: [
    all('competition_admin'),
    { group: 'branch_manager', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: [securityContext.team_id] },
      { member: 'branch_id', operator: 'equals', values: [securityContext.branch_id] }] } },
    { group: 'representative', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: [securityContext.team_id] },
      { member: 'representative_id', operator: 'equals', values: [securityContext.representative_id] }] } },
  ],
  cubes: [{ join_path: representative_league, includes: [
    'representatives', 'services', 'approved_cases', 'total_points', 'avg_score', 'completion_rate', 'on_time_rate',
    'representative_id', 'representative_name', 'team_id', 'branch_id', 'manager_id', 'league_member',
    'assigned_cases', 'rank_in_team'] }],
});
