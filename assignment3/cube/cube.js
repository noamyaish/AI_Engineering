// Cube configuration for the bank service league.
//
// Identity comes only from a server-issued HS256 JWT (CUBEJS_API_SECRET) or,
// for Superset, from the SQL API login checked below. Nothing a browser, a
// form field or a model prompt sends can create or widen a security context.
// Row-level access policies live in the data model (model/*.js).

const ROLES = new Set([
  'representative',
  'branch_manager',
  'evaluator',
  'league_viewer',
  'competition_admin',
]);
// Roles whose data is scoped to one team must carry team_id; an evaluator
// carries the list of teams handed to them. Row filters in the model read
// these claims, so a token without them must never reach a query.
const TEAM_SCOPED = new Set(['representative', 'branch_manager']);
const ID = /^[A-Za-z0-9_-]{1,32}$/;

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
  const isId = (v) => typeof v === 'string' && ID.test(v);
  if (TEAM_SCOPED.has(role) && !isId(claims.team_id)) {
    fail('A team-scoped role requires team_id');
  }
  if (role === 'branch_manager' && !isId(claims.branch_id)) {
    fail('A branch manager token requires branch_id');
  }
  if (role === 'representative' && !isId(claims.representative_id)) {
    fail('A representative token requires representative_id');
  }
  if (role === 'evaluator' && !(Array.isArray(claims.teams) && claims.teams.length > 0 && claims.teams.every(isId))) {
    fail('An evaluator token requires the list of teams');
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
