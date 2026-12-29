// Bank service league - semantic layer (stage 3b: hierarchy + service).
//
// Base cubes are private (public: false): one per Iceberg table, read from
// Doris through the external catalog `lake` as cube_reader. Consumers query
// only the views at the bottom, which expose the members meant for them.
// Structure follows paulavrahami/kafka-python-lesson @ fe0271c
// (iceberg_workshop/cube_bank_lab/conf/model/bank.js): private cubes,
// public views, access_policy per group.
//
// Joins are all many_to_one from the fine grain to the coarse one, so a
// measure is always counted at its own grain and never multiplied by a join.
//
// Access (stage 5, section 10): every view has its own policy list. Row
// filters take their values only from the server-signed JWT (securityContext,
// validated in cube.js); a filter the client sends is ANDed with them, so it
// can narrow a result but never widen it. A group with no policy here is
// denied, so league_viewer (Superset's shared account) cannot read customers
// or services.

const NS = 'lake.bank_service';

// Functions, not shared constants: Cube expands the policy object in place
// while compiling a view, so one array reused by several views left all but
// one of them with every member hidden (measured on v1.8.39).
//
// Row filters are written inline in every view on purpose: Cube turns
// `securityContext` into a per-query value only at the literal path
// access_policy.N.row_level.filters.N.values of the view definition, so a
// helper function that builds the filter fails with "securityContext is not
// defined".
const admin = () => ({ group: 'competition_admin', member_level: { includes: '*' }, row_level: { allow_all: true } });

// ---------------------------------------------------------------- dimensions

cube('teams', {
  public: false,
  sql_table: `${NS}.dim_teams`,
  title: 'קבוצות',
  measures: {
    count: { type: 'count', title: 'מספר קבוצות' },
  },
  dimensions: {
    team_id: { sql: 'team_id', type: 'string', primary_key: true, public: true, title: 'מזהה קבוצה' },
    team_name: { sql: 'team_name', type: 'string', title: 'שם קבוצה' },
    league_member: { sql: 'league_member', type: 'boolean', title: 'משתתפת בליגה',
      description: 'false לקבוצת בדיקות הקבלה T99, שאינה בדירוג' },
  },
});

cube('managers', {
  public: false,
  sql_table: `${NS}.dim_managers`,
  title: 'מנהלי סניפים',
  dimensions: {
    manager_id: { sql: 'manager_id', type: 'string', primary_key: true, public: true, title: 'מזהה מנהל' },
    manager_name: { sql: 'manager_name', type: 'string', title: 'שם מנהל' },
    branch_id: { sql: 'branch_id', type: 'string', title: 'הסניף שהמנהל מנהל' },
  },
});

cube('branches', {
  public: false,
  sql_table: `${NS}.dim_branches`,
  title: 'סניפים',
  joins: {
    teams: { relationship: 'many_to_one', sql: `${CUBE}.team_id = ${teams}.team_id` },
    managers: { relationship: 'many_to_one', sql: `${CUBE}.manager_id = ${managers}.manager_id` },
  },
  measures: {
    count: { type: 'count', title: 'מספר סניפים' },
  },
  dimensions: {
    branch_id: { sql: 'branch_id', type: 'string', primary_key: true, public: true, title: 'מזהה סניף' },
    branch_name: { sql: 'branch_name', type: 'string', title: 'שם סניף' },
    team_id: { sql: 'team_id', type: 'string', title: 'מזהה קבוצה' },
    manager_id: { sql: 'manager_id', type: 'string', title: 'מזהה מנהל הסניף' },
  },
});

cube('representatives', {
  public: false,
  sql_table: `${NS}.dim_representatives`,
  title: 'נציגי שירות',
  joins: {
    branches: { relationship: 'many_to_one', sql: `${CUBE}.branch_id = ${branches}.branch_id` },
  },
  measures: {
    count: { type: 'count', title: 'מספר נציגים' },
  },
  dimensions: {
    representative_id: { sql: 'representative_id', type: 'string', primary_key: true, public: true,
      title: 'מזהה נציג' },
    representative_name: { sql: 'representative_name', type: 'string', title: 'שם נציג' },
    manager_id: { sql: 'manager_id', type: 'string', title: 'מזהה המנהל הישיר',
      description: 'המנהל שהנציג כפוף לו, לפי טבלת הנציגים' },
    branch_id: { sql: 'branch_id', type: 'string', title: 'מזהה סניף' },
    team_id: { sql: 'team_id', type: 'string', title: 'מזהה קבוצה' },
  },
});

cube('customers', {
  public: false,
  // assigned_representatives = '|R101B|R102A|': the representatives the
  // customer was assigned to (dim_case_assignments) or who handled one of the
  // customer's services. Used only by the representative row filter.
  sql: `
    SELECT c.*, CONCAT('|', GROUP_CONCAT(DISTINCT x.representative_id, '|'), '|') AS assigned_representatives
    FROM ${NS}.dim_customers c
    LEFT JOIN (
      SELECT customer_id, representative_id FROM ${NS}.dim_case_assignments
      UNION SELECT customer_id, representative_id FROM ${NS}.service_current
    ) x ON x.customer_id = c.customer_id
    GROUP BY c.customer_id, c.customer_name, c.branch_id, c.team_id`,
  title: 'לקוחות',
  joins: {
    branches: { relationship: 'many_to_one', sql: `${CUBE}.branch_id = ${branches}.branch_id` },
  },
  measures: {
    count: { type: 'count', title: 'מספר לקוחות' },
  },
  dimensions: {
    customer_id: { sql: 'customer_id', type: 'string', primary_key: true, public: true, title: 'מזהה לקוח' },
    customer_name: { sql: 'customer_name', type: 'string', title: 'שם לקוח' },
    branch_id: { sql: 'branch_id', type: 'string', title: 'מזהה סניף' },
    team_id: { sql: 'team_id', type: 'string', title: 'מזהה קבוצה' },
    assigned_representatives: { sql: 'assigned_representatives', type: 'string', title: 'נציגים משויכים',
      description: 'מזהי הנציגים שהלקוח שויך אליהם או שטיפלו בשירות שלו, מופרדים ב־|' },
  },
});

cube('cases', {
  public: false,
  sql_table: `${NS}.dim_cases`,
  title: 'מקרי תחרות',
  dimensions: {
    case_id: { sql: 'case_id', type: 'string', primary_key: true, public: true, title: 'מזהה מקרה' },
    round: { sql: '`round`', type: 'number', title: 'סבב' },
    title_he: { sql: 'title_he', type: 'string', title: 'כותרת המקרה' },
    service_type: { sql: 'service_type', type: 'string', title: 'סוג שירות' },
    priority: { sql: 'priority', type: 'string', title: 'דחיפות' },
    first_response_target_minutes: { sql: 'first_response_target_minutes', type: 'number',
      title: 'יעד תגובה ראשונה (דקות)' },
  },
});

// ------------------------------------------------------------- curated facts

cube('service_current', {
  public: false,
  sql_table: `${NS}.service_current`,
  title: 'מצב שירות נוכחי',
  description: 'שורה אחת לכל service_id; המצב לפי הגרסה הגבוהה, הבעלות לפי אירוע הפתיחה.',
  joins: {
    customers: { relationship: 'many_to_one', sql: `${CUBE}.customer_id = ${customers}.customer_id` },
    representatives: { relationship: 'many_to_one',
      sql: `${CUBE}.representative_id = ${representatives}.representative_id` },
    cases: { relationship: 'many_to_one', sql: `${CUBE}.case_id = ${cases}.case_id` },
  },
  measures: {
    count: { type: 'count', title: 'מספר שירותים', description: 'מספר service_id ייחודיים' },
    open_count: { type: 'count', title: 'שירותים פתוחים', description: 'כל סטטוס שאינו closed',
      filters: [{ sql: `${CUBE}.status <> 'closed'` }] },
    closed_count: { type: 'count', title: 'שירותים סגורים',
      filters: [{ sql: `${CUBE}.status = 'closed'` }] },
    reopened_count: { type: 'count', title: 'שירותים שנפתחו מחדש',
      filters: [{ sql: `${CUBE}.reopen_count > 0` }] },
    ownership_changed_count: { type: 'count', title: 'שירותים עם שינוי שיוך',
      description: 'ownership_variants > 1: אירוע מאוחר ציין נציג, לקוח או סניף אחרים',
      filters: [{ sql: `${CUBE}.ownership_variants > 1` }] },
    avg_first_response_minutes: { type: 'avg', title: 'זמן ממוצע לתגובה ראשונה (דקות)',
      sql: `TIMESTAMPDIFF(MINUTE, ${CUBE}.opened_at, ${CUBE}.first_response_at)`,
      description: 'רק שירותים שיש להם גם פתיחה וגם תגובה ראשונה' },
  },
  dimensions: {
    service_id: { sql: 'service_id', type: 'string', primary_key: true, public: true, title: 'מזהה שירות' },
    team_id: { sql: 'team_id', type: 'string', title: 'מזהה קבוצה' },
    case_id: { sql: 'case_id', type: 'string', title: 'מזהה מקרה' },
    branch_id: { sql: 'branch_id', type: 'string', title: 'מזהה סניף' },
    manager_id: { sql: 'manager_id', type: 'string', title: 'מזהה מנהל' },
    representative_id: { sql: 'representative_id', type: 'string', title: 'מזהה נציג אחראי' },
    customer_id: { sql: 'customer_id', type: 'string', title: 'מזהה לקוח' },
    channel: { sql: 'channel', type: 'string', title: 'ערוץ' },
    status: { sql: 'status', type: 'string', title: 'סטטוס נוכחי',
      description: 'open / in_progress / resolved / closed' },
    state_version: { sql: 'state_version', type: 'number', title: 'גרסת המצב' },
    last_event_type: { sql: 'last_event_type', type: 'string', title: 'סוג האירוע האחרון' },
    is_closed: { sql: 'is_closed', type: 'boolean', title: 'סגור' },
    closure_event_id: { sql: 'closure_event_id', type: 'string', title: 'מזהה אירוע הסגירה' },
    closure_version: { sql: 'closure_version', type: 'number', title: 'גרסת הסגירה' },
    reopen_count: { sql: 'reopen_count', type: 'number', title: 'מספר פתיחות מחדש' },
    event_count: { sql: 'event_count', type: 'number', title: 'מספר אירועים בשירות' },
    ownership_variants: { sql: 'ownership_variants', type: 'number', title: 'מספר שיוכים שונים' },
    opened_at: { sql: 'opened_at', type: 'time', title: 'זמן פתיחה' },
    first_response_at: { sql: 'first_response_at', type: 'time', title: 'זמן תגובה ראשונה' },
    closed_at: { sql: 'closed_at', type: 'time', title: 'זמן סגירה' },
  },
});

cube('service_events', {
  public: false,
  sql_table: `${NS}.service_events`,
  title: 'היסטוריית אירועי שירות',
  description: 'אירוע תקין אחד לכל event_id, אחרי טיפול בכפילויות.',
  joins: {
    service_current: { relationship: 'many_to_one',
      sql: `${CUBE}.service_id = ${service_current}.service_id` },
  },
  measures: {
    count: { type: 'count', title: 'מספר אירועים', description: 'COUNT(event_id) אחרי טיפול בכפילויות' },
    services: { type: 'count_distinct', sql: 'service_id', title: 'מספר שירותים שונים' },
    max_version: { type: 'max', sql: 'event_version', title: 'גרסה מקסימלית' },
  },
  dimensions: {
    event_id: { sql: 'event_id', type: 'string', primary_key: true, public: true, title: 'מזהה אירוע' },
    service_id: { sql: 'service_id', type: 'string', title: 'מזהה שירות' },
    team_id: { sql: 'team_id', type: 'string', title: 'מזהה קבוצה' },
    case_id: { sql: 'case_id', type: 'string', title: 'מזהה מקרה' },
    branch_id: { sql: 'branch_id', type: 'string', title: 'מזהה סניף' },
    representative_id: { sql: 'representative_id', type: 'string', title: 'מזהה נציג' },
    event_type: { sql: 'event_type', type: 'string', title: 'סוג אירוע' },
    event_version: { sql: 'event_version', type: 'number', title: 'גרסת אירוע',
      description: 'הסדר העסקי בתוך השירות; קובע את המצב, לא זמן ההגעה' },
    status: { sql: 'status', type: 'string', title: 'סטטוס אחרי האירוע' },
    channel: { sql: 'channel', type: 'string', title: 'ערוץ' },
    occurred_at: { sql: 'occurred_at', type: 'time', title: 'זמן האירוע' },
  },
});

// --------------------------------------------------------------------- views

view('Customers', {
  title: 'לקוחות',
  description: 'לקוח אחד ושיוכו הארגוני: סניף, מנהל הסניף וקבוצה. שאלה לדוגמה: כמה לקוחות יש בסניף שלי?',
  access_policy: [
    admin(),
    { group: 'branch_manager', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: [securityContext.team_id] },
      { member: 'branch_id', operator: 'equals', values: [securityContext.branch_id] }] } },
    { group: 'representative', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: [securityContext.team_id] },
      { member: 'assigned_representatives', operator: 'contains', values: [`|${securityContext.representative_id}|`] }] } },
  ],
  cubes: [
    { join_path: customers, includes: [
      { name: 'count', alias: 'customer_count' }, 'customer_id', 'customer_name', 'branch_id', 'team_id',
      'assigned_representatives'] },
    { join_path: customers.branches, includes: ['branch_name', 'manager_id'] },
    { join_path: customers.branches.managers, includes: ['manager_name'] },
    { join_path: customers.branches.teams, includes: ['team_name', 'league_member'] },
  ],
});

view('Representatives', {
  title: 'נציגים',
  description: 'נציג, המנהל שהוא כפוף לו, הסניף והקבוצה. שאלה לדוגמה: מי הנציגים הכפופים לי?',
  access_policy: [
    admin(),
    { group: 'branch_manager', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: [securityContext.team_id] },
      { member: 'branch_id', operator: 'equals', values: [securityContext.branch_id] }] } },
    { group: 'representative', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: [securityContext.team_id] },
      { member: 'representative_id', operator: 'equals', values: [securityContext.representative_id] }] } },
  ],
  cubes: [
    { join_path: representatives, includes: [
      { name: 'count', alias: 'representative_count' }, 'representative_id', 'representative_name',
      'manager_id', 'branch_id', 'team_id'] },
    { join_path: representatives.branches, includes: [
      'branch_name', { name: 'manager_id', alias: 'branch_manager_id' }] },
    { join_path: representatives.branches.managers, includes: ['manager_name'] },
    { join_path: representatives.branches.teams, includes: ['team_name', 'league_member'] },
  ],
});

view('Service', {
  title: 'שירות',
  description: 'שירות נוכחי אחד, עם לקוח, נציג, סניף ומקרה. שאלה לדוגמה: כמה שירותים פתוחים וסגורים?',
  access_policy: [
    admin(),
    { group: 'branch_manager', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: [securityContext.team_id] },
      { member: 'branch_id', operator: 'equals', values: [securityContext.branch_id] }] } },
    { group: 'representative', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: [securityContext.team_id] },
      { member: 'representative_id', operator: 'equals', values: [securityContext.representative_id] }] } },
    { group: 'evaluator', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: securityContext.teams }] } },
  ],
  cubes: [
    { join_path: service_current, includes: [
      { name: 'count', alias: 'service_count' }, 'open_count', 'closed_count', 'reopened_count',
      'ownership_changed_count', 'avg_first_response_minutes',
      'service_id', 'team_id', 'case_id', 'branch_id', 'manager_id', 'representative_id', 'customer_id',
      'channel', 'status', 'state_version', 'last_event_type', 'is_closed', 'closure_event_id',
      'closure_version', 'reopen_count', 'event_count', 'ownership_variants',
      'opened_at', 'first_response_at', 'closed_at'] },
    { join_path: service_current.customers, includes: ['customer_name'] },
    { join_path: service_current.representatives, includes: ['representative_name'] },
    { join_path: service_current.cases, includes: [
      { name: 'title_he', alias: 'case_title' }, 'round', 'service_type', 'priority',
      'first_response_target_minutes'] },
  ],
});

view('ServiceEvents', {
  title: 'אירועי שירות',
  description: 'אירוע שירות אחד, אחרי טיפול בכפילויות. שאלה לדוגמה: כמה אירועים נרשמו לכל שירות ובאיזה סדר?',
  access_policy: [
    admin(),
    { group: 'branch_manager', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: [securityContext.team_id] },
      { member: 'branch_id', operator: 'equals', values: [securityContext.branch_id] }] } },
    { group: 'representative', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: [securityContext.team_id] },
      { member: 'representative_id', operator: 'equals', values: [securityContext.representative_id] }] } },
    { group: 'evaluator', member_level: { includes: '*' }, row_level: { filters: [
      { member: 'team_id', operator: 'equals', values: securityContext.teams }] } },
  ],
  cubes: [
    { join_path: service_events, includes: [
      { name: 'count', alias: 'event_count' }, { name: 'services', alias: 'service_count' }, 'max_version',
      'event_id', 'service_id', 'team_id', 'case_id', 'branch_id', 'representative_id',
      'event_type', 'event_version', 'status', 'channel', 'occurred_at'] },
    { join_path: service_events.service_current, includes: [
      { name: 'status', alias: 'service_current_status' },
      { name: 'state_version', alias: 'service_state_version' }] },
  ],
});
