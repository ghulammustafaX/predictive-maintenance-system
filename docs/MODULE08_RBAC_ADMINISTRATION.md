# Module 08 RBAC, user administration, and audit integrity

## Route authorization inventory

**A** is Admin, **M** is Maintenance Engineer, **F** is Floor Operator, and **V** is Viewer. Authenticated routes allow all four roles with a valid active PMS access session plus any listed ownership checks. All role-restricted dependencies delegate to get_current_user, which checks token type, expiry, revocation, credential version, and the current user row. Protected routes return HTTP 401 when the access session is missing or invalid and HTTP 403 when an authenticated role lacks permission. Credential and eligibility checks inside otherwise authorized operations can also return 400, 401, 403, or 409 as applicable. Public and infrastructure routes have no PMS access-token requirement. The infrastructure endpoints remain reachable in the current app and can be restricted at the deployment edge. CORS middleware handles preflight independently of the route permissions.

| Method | Path | Access | Dependency or credential gate | Changes state |
| --- | --- | --- | --- | --- |
| GET | /api/health | Infrastructure | None | No |
| GET, HEAD | /openapi.json, /docs, /docs/oauth2-redirect, /redoc | Infrastructure | FastAPI built-ins | No |
| GET | /api/auth/config | Public | None | No |
| POST | /api/auth/register | Public | Validation and rate limits | Yes |
| POST | /api/auth/login | Public | Password, verification and rate limits | Yes |
| POST | /api/auth/google | Public | Verified Google ID token and rate limits | Yes |
| GET, POST | /api/auth/verify-email | Public | One-time verification token and rate limits | Yes |
| POST | /api/auth/resend-verification | Public | Eligibility and rate limits | Yes |
| POST | /api/auth/forgot-password | Public | Eligibility and rate limits | Yes |
| POST | /api/auth/reset-password | Public | One-time reset token and rate limits | Yes |
| POST | /api/auth/refresh | Public | PMS refresh token, family and rate limits | Yes |
| GET | /api/auth/me | Authenticated | get_current_user | No |
| POST | /api/auth/logout | Authenticated | get_current_user, session recheck | Yes |
| POST | /api/auth/set-password | Authenticated | get_current_user, session recheck, initial-password eligibility | Yes |
| POST | /api/auth/change-password | Authenticated | get_current_user, session recheck and current password | Yes |
| POST | /api/auth/google/link | Authenticated | get_current_user, session recheck and both identity proofs | Yes |
| GET | /api/auth/users | A | Admin router, require_role(Admin) | No |
| GET | /api/auth/audit | A | Admin router, require_role(Admin) | No |
| PATCH | /api/auth/users/{user_id}/role | A | Admin router, require_role(Admin) and locked recheck | Yes |
| GET | /api/dashboard/live | A, M, V | require_role(A, M, V) | No |
| GET | /api/fleet/status | A, M, F, V | require_role(A, M, F, V) | No |
| GET | /api/engines/{engine_id}/telemetry | A, M, F, V | require_role(A, M, F, V) | No |
| GET | /api/engines/{engine_id}/rul/latest | A, M, F, V | require_role(A, M, F, V) | No |
| GET | /api/engines/{engine_id}/rul/history | A, M, F, V | require_role(A, M, F, V) | No |
| GET | /api/anomalies | A, M, F, V | require_role(A, M, F, V) | No |
| GET | /api/anomalies/{event_id} | A, M, F, V | require_role(A, M, F, V) | No |
| POST | /api/anomalies/detect | A, M | require_role(A, M) | Yes |
| GET | /api/alerts | A, M, F, V | require_role(A, M, F, V) | No |
| GET | /api/alerts/{alert_id} | A, M, F, V | require_role(A, M, F, V) | No |
| GET | /api/alerts/{alert_id}/audit | A, M, F, V | require_role(A, M, F, V) | No |
| POST | /api/alerts/{alert_id}/acknowledge | A, M | require_role(A, M) | Yes |
| POST | /api/alerts/{alert_id}/resolve | A | require_role(A) | Yes |
| POST | /api/alerts/evaluate-rul | A, M | require_role(A, M) | Yes |
| POST | /api/alerts/from-anomaly/{event_id} | A, M | require_role(A, M) | Yes |

### Role matrix

| Operation | A | M | F | V |
| --- | --- | --- | --- | --- |
| Own account information, password, linking, and logout | Yes | Yes | Yes | Yes |
| Fleet, telemetry, RUL, anomalies, alerts, and individual alert audit | Yes | Yes | Yes | Yes |
| Live dashboard API | Yes | Yes | No | Yes |
| Run detection, promote anomalies, acknowledge alerts, evaluate RUL | Yes | Yes | No | No |
| Resolve alerts | Yes | No | No | No |
| Search users, assign other users' roles, read the authentication audit | Yes | No | No | No |

Public registration always creates a Viewer, even when privileged role or account fields are submitted. The authentication audit is separate from the alert lifecycle audit. The existing Floor Operator restriction on the live dashboard was preserved. Future modules do not inherit permissions from this matrix. Review each added route and extend the tested inventory with its explicit access policy.

The existing protected API routes already had bearer dependencies. The admin router now also has a shared admin dependency, so a new route mounted under that router inherits the guard. The inventory test checks every schema operation for classification and declared security. ASGI tests exercise the protected operations against the real dependencies. Infrastructure health retains its public status response without disclosing internal InfluxDB configuration.

## Directory and administration

The admin directory uses the existing array response with additive provider metadata. It selects only the fields that it displays. Search matches literal name and email text, and can be combined with role, activation, verification, and provider filters. User and authentication audit lists support limit 1–200, offset 0–10,000, stable ordering with an ID tie-breaker, and an X-Has-More response header. Offset pages can shift as other users write new rows. The dashboard has independent filters and paging, discards stale results, clears data on permission loss, confirms role changes, and disables duplicate saves.

An admin role change takes a shared transaction lock, rechecks the administrator and access session, locks the target, and then commits the mutation with its audit entry. Concurrent demotions cannot both pass the guard. Self-role changes are rejected, and a repeated request to set the already-current role does not add duplicate audit evidence. A stored unrecognized role cannot authorize an API request.

The available scope identifies role administration and account status. It does not establish an activation or deactivation API requirement, so the dashboard displays status without changing it. Disabled accounts are denied on access and refresh. A recorded family revocation survives a status change until the family deadline. Directly disabling and reactivating a database row does not establish a new credential or family stamp for otherwise unrevoked sessions. Before any separately authorized reactivation, invalidate previously issued sessions under an approved procedure. Rotating the PMS signing key is the current option that also covers Google-only accounts and signs every user out.

## Audit catalog and attribution

| Event | Meaning |
| --- | --- |
| register, google_register | Local registration or verified Google registration |
| login_success, login_failed, google_login, google_login_failed | Authentication outcome |
| email_verified, verification_resent | Email confirmation or resend |
| forgot_password_requested, password_reset | Eligible reset issuance or completion |
| set_password, change_password | Initial local password or current-password change |
| google_account_linked | Verified local and Google identity linked |
| logout, refresh_replay | Family revoked by logout or confirmed replay |
| role_changed | One administrator changed another user's role |

The existing user_id column records authenticated actors for administrative changes. New role changes store a versioned JSON detail containing the target ID and the two role values, with no schema change. The audit response exposes actor_user_id and target_user_id separately. Historical role-change rows whose actor/target cannot be proven are marked legacy_unverified. In public failure and recovery records, a matched account is the target, not proof of who made the request. Successful mutations use one database transaction with their audit insert. UTC timestamps and peer addresses follow the existing database convention. The admin audit response projects controlled details rather than returning historical free text. Audit access remains admin-only. The application provides no audit edit endpoint. Database-level immutability is not enforced.

## Stage 2 persistence and browser review

Canonical UUID token identifiers cannot collide with family: or limit: keys. Family and expiry semantics are unchanged. Throttle reservations use bounded exact lookups on the existing primary key to find contiguous slots, instead of counting a prefix with a potentially unindexed scan. The complexity is logarithmic in the configured ceiling. Global budgets bound marker creation per window, and rejected attempts reserve no new markers. Successful reservations run bounded expiry cleanup. The cleanup command remains available for idle periods and retains unexpired enforcement rows and audit history. Authentication database failures fail closed with a generic error.

The expiry-only cleanup queries have bounded delete batches but no dedicated expiry index in the current schema. PostgreSQL lock contention, planner behavior, and maintenance under sustained load have not been measured. An additional index should be considered only with production-sized query evidence and approval. The SQLite tests verify transaction and cleanup behavior offline, not PostgreSQL concurrency.

Web Locks coordinates same-origin refresh across compatible browser tabs. Without Web Locks the browser coalesces refresh only within a tab. Two uncoordinated tabs can submit the same token and trigger the server's fail-closed family revocation. Lost successful refresh responses can have the same result. Stage 4 should cover the complete browser authentication journey, including expired sessions, multi-tab behavior, admin flows, and production deployment assumptions.

See [OWASP authorization guidance](https://cheatsheetseries.owasp.org/cheatsheets/Authorization_Cheat_Sheet.html) and [Stage 2 session security](MODULE08_SESSION_SECURITY.md).