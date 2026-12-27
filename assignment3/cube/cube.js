// Cube configuration for the bank service league.
//
// Identity comes only from a server-issued HS256 JWT (CUBEJS_API_SECRET) or,
// for Superset, from the SQL API login checked below. Nothing a browser, a
// form field or a model prompt sends can create or widen a security context.
// Row-level access policies live in the data model (model/*.yml).

const ROLES = new Set([
  'representative',
  'branch_manager',
  'evaluator',
  'league_viewer',
  'competition_admin',
]);
// Roles whose data is scoped to one team must carry team_id.
const TEAM_SCOPED = new Set(['representative', 'branch_manager', 'evaluator']);

function fail(message) {
  throw new Error(message);
}

function validateClaims(claims) {
  if (!claims || typeof claims.sub !== 'string' || claims.sub === '') {
    fail('The token has no subject');
  }
  if (!Array.isArray(claims.groups) || claims.groups.length !== 1 || !ROLES.has(claims.groups[0])) {
    fail('The principal must hold exactly one known league role');
  }
  const role = claims.groups[0];
  if (TEAM_SCOPED.has(role) && typeof claims.team_id !== 'string') {
    fail('A team-scoped role requires team_id');
  }
  if (role === 'branch_manager' && typeof claims.branch_id !== 'string') {
    fail('A branch manager token requires branch_id');
  }
  if (role === 'representative' && typeof claims.representative_id !== 'string') {
    fail('A representative token requires representative_id');
  }
  return claims;
}

module.exports = {
  scheduledRefreshTimer: false,
  jwt: { algorithms: ['HS256'] },

  extendContext: ({ securityContext }) => ({ securityContext: validateClaims(securityContext) }),

  contextToGroups: ({ securityContext }) => securityContext?.groups || [],

  // Superset's shared SQL account may only ever see the aggregate league.
  checkSqlAuth: (_req, user) => {
    if (user !== process.env.A3_CUBE_SQL_LEAGUE_USER) {
      fail('Unknown SQL API user');
    }
    return {
      password: process.env.A3_CUBE_SQL_LEAGUE_PASSWORD,
      securityContext: { sub: 'superset_league', groups: ['league_viewer'] },
    };
  },
  canSwitchSqlUser: () => false,

  // Backend clients only: no wildcard CORS, no public playground.
  http: { cors: { origin: false } },
};
