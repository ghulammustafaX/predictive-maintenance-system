# Module 08 implementation and offline acceptance

Module 08 extends the existing PMS authentication service and its dashboard integration. It covers local registration and email confirmation, local and Google sign-in, password setup/change/reset, signed access and refresh sessions, four-role authorization, user administration, and security auditing.

## Implementation status

| Requirement | Status |
| --- | --- |
| Local registration, confirmation, login and recovery | Implemented and verified offline through the existing pages and actual ASGI endpoints |
| Google account creation, returning sign-in, and explicit linking with current-password proof | Implemented and verified with mocked identity claims; live Google and historical-link review remain release requirements |
| Google-only initial local password and local password change | Implemented and verified offline, including session invalidation |
| Access expiration, bounded refresh families, replay revocation and logout | Implemented and verified offline |
| Same-tab and cross-tab refresh coordination | Verified offline with same-tab coalescing and simulated Web Locks. Cross-tab fallback without Web Locks is partial and fails closed |
| Four-role authorization, user directory, role changes and audit | Implemented and verified offline. The Floor Operator live-API scope question remains open |
| Admin account deletion, activation or deactivation | Outside approved scope. The admin directory displays current account state |
| Infrastructure and providers | Implemented configuration and controls await PostgreSQL, live Google, SMTP, proxy and TLS validation |

See the [Stage 1 authentication audit](MODULE08_AUTH_SECURITY.md), [Stage 2 session and abuse controls](MODULE08_SESSION_SECURITY.md), and [Stage 3 route inventory and administration](MODULE08_RBAC_ADMINISTRATION.md). Where earlier notes describe pre-Stage 4 browser behavior, the current behavior is described here.

## Architecture and browser workflows

The existing FastAPI app validates bearer access tokens, checks the current user and role in the database, and rejects disabled users. Google login uses a verified subject, and a matching email alone provides no linking authority. Link Google from a verified local account's profile with the current password. A Google-only account can set its initial local password from Profile. Login, registration, verification resend, password recovery, and password changes use the existing routes and styling.

The shared request layer bounds authentication requests, distinguishes throttling, invalid responses, denied permissions, and unreachable servers, and displays controlled messages. Verification and reset pages capture the link token in memory, clear the URL, and submit the token in a JSON body. The pages use accessible labels and alert/status regions. The dashboard uses escaped account values, a keyboard-operable profile control, and a role refresh when the page regains focus. The admin page keeps its existing layout, filters, bounded pagination, confirmation prompts, actor/target attribution, and legacy-attribution warning.

The API uses 30-minute access tokens and a seven-day absolute session lifetime by default. A refresh rotates once and preserves the family deadline. Confirmed replay revokes that family. Password set, change, and reset invalidate previously issued sessions. The browser stores the pair atomically in local storage and retries a protected request at most once. A new local session generation prevents replaying a stale request with a different sign-in. A 403 leaves the signed-in session alone. An unrecoverable 401 clears it and takes the user to sign-in. Retriable failures such as throttling retain the token pair.

Auth requests bypass the browser cache. The client discards corrupt sessions and checks the refresh token expiry and absolute session deadline before using stored credentials. It checks again when the cleanup timer fires or another tab replaces the session. A suspended or closed browser can delay cleanup until the next visit. These client checks are only for cleanup. Server signature and revocation checks remain authoritative. Active tokens remain accessible to scripts allowed on the page.

Web Locks serializes rotation across same-origin tabs where available. Other browsers only coalesce refresh inside a tab. Two concurrent tabs without Web Locks, or a lost response after committed rotation, can trigger the server's fail-closed replay policy. Browser sign-out always clears the local pair, but the server can only revoke the family if it receives an authorized logout. Local-storage bearer tokens remain accessible to scripts running in the origin. No cookie architecture was introduced.

Every page that loads the shared sign-in helper now restricts scripts through a Content Security Policy. It allows local scripts, the exact inline startup snippets identified by their hashes, and specific Google Identity or Chart.js URLs where needed. If you edit a startup snippet, update its hash and run the Module 08 frontend checks. Avoid rewriting inline whitespace when serving the HTML. Test the deployed provider and dashboard flows in a browser.

The helper removes obsolete split token keys. Anyone relying on those keys must sign in again. Current shared sessions keep working. Password reset and email verification pages suppress the referrer so their links stay out of outgoing request headers. These changes reduce exposure while the current session remains readable by permitted scripts.


## Roles and administration

| Permission | Admin | Maintenance Engineer | Floor Operator | Viewer |
| --- | --- | --- | --- | --- |
| Own profile, passwords, linking and logout | Yes | Yes | Yes | Yes |
| Read fleet, telemetry, RUL, anomalies, alerts and individual alert audit | Yes | Yes | Yes | Yes |
| Live dashboard API | Yes | Yes | No | Yes |
| Detect anomalies, promote anomalies, acknowledge alerts and evaluate RUL alerts | Yes | Yes | No | No |
| Resolve alerts, manage user roles and read authentication audit | Yes | No | No | No |

The current route contract excludes Floor Operators from GET /api/dashboard/live. They can read the fleet, telemetry, RUL, anomaly and alert APIs, including data routes used by the dashboard. The available scope does not resolve whether they should also have access to the aggregate live API. Backend permissions were preserved. The [route inventory](MODULE08_RBAC_ADMINISTRATION.md#route-authorization-inventory) lists all 34 API operations and the framework routes.

User and audit lists retain their array response and use a pagination header. Admins cannot change their own role or demote the last active admin. Role changes and their audit rows commit in one transaction. The actor and target are distinct in current audit entries. Historical role changes with uncertain attribution are marked accordingly. Audit integrity is application-enforced and does not have database-level immutability.

## Rate limits and production rollout

Fixed-window, database-backed IP, account or token, and global budgets cover the eight public authentication operations. The policy and environment keys are listed in the [Stage 2 configuration table](MODULE08_SESSION_SECURITY.md#rate-limits). The API returns HTTP 429 with Retry-After and exposes the header to the browser. Quota cleanup and session markers reuse existing PostgreSQL-compatible storage.

- Deploy API workers together with a consistent high-entropy JWT key and policy configuration. Users must sign in again after rollout. Reissue outstanding verification and password-reset links stored as plaintext before Stage 1. The digest lookup cannot consume them.
- Serve the frontend and configured API over HTTPS. Non-loopback pages default to their own origin, so route the API there or configure an explicit HTTPS PMS_API_BASE. Configure frontend origins, SMTP STARTTLS, and trusted proxy peers. Keep request logs free of recovery query values and credentials.
- Review historical Google links with an authorized read-only report and confirm ownership before remedial action. No production data review was performed.
- Roll back workers together if needed. Rolling back to a build that lacks session-family enforcement can restore acceptance of tokens under the same signing key. Use a coordinated signing-key rotation through the approved deployment process if reverting across the security boundary. Users then sign in again. No schema migration is required.

## Offline evidence and limits

Stage 4's DOM tests execute the shipped HTML and JavaScript with jsdom and Node. The acceptance harness bridges DOM requests to actual FastAPI routes through process I/O, using temporary SQLite databases, deterministic clocks, and mocked Google and mail delivery. It does not start a server. The existing backend suites independently verify expiry, audit rollback, concurrent refresh/reset, last-admin protection, and every protected route.

The candidate is ready for final review of the offline evidence. Production acceptance still requires PostgreSQL lock and concurrency verification, live Google and SMTP, proxy and TLS checks, a real-browser run with the deployed configuration, and historical Google link review. Local-storage script exposure and cross-tab replay without Web Locks remain security limitations. The Floor Operator aggregate-route decision remains an explicit scope item. No production readiness claim is made.
### Verification results

| Suite | Passed | Failed | Skipped | Passing subtests | Warnings |
| --- | ---: | ---: | ---: | ---: | ---: |
| Existing Module 08 Stages 1–3 | 120 | 0 | 0 | 0 | 3 |
| Stage 4 frontend and FastAPI acceptance | 10 | 0 | 0 | 0 | 1 |
| Module 07 | 119 | 0 | 0 | 0 | 1 |
| Modules 04–06 | 737 | 0 | 0 | 5 | 0 |

The warnings are the existing Starlette test-client and FastAPI startup deprecations. All 195 Python files compiled. Changed JavaScript and inline scripts parsed, Compose YAML loaded, and Git whitespace checks passed.

See [OWASP guidance on browser storage](https://cheatsheetseries.owasp.org/cheatsheets/HTML5_Security_Cheat_Sheet.html#local-storage) for the residual risk of JavaScript-readable session tokens.

## Final candidate review

The baseline source describes registration and login, confirmation and recovery, password security, refresh and expiry, role definitions, route authorization and audit logging. The table above maps those capabilities and the four stage briefs to offline evidence. A separate authoritative original requirements specification was unavailable. Full original scope compliance remains unconfirmed.

### Client compatibility

Existing paths remain. POST verification and authenticated Google linking are additive. Registration always assigns Viewer. Clients must handle 429 with Retry-After, bounded token inputs, sanitized validation errors, explicit identity conflicts, and reauthentication on session invalidation. The public health response retains status and latest_points and removes influxdb_url, bucket and measurement. User lists add auth_provider. Directory and audit results use bounded pages with X-Has-More. Audit details are filtered and actor and target attribution are distinct. Existing anomaly and alert permissions are unchanged.

### Persistence and rollback

The baseline ORM declares an unbounded string primary key and UTC-naive expiry for revoked_tokens. No schema migration is needed against that definition. Verify deployed column widths and constraints before rollout. Consumed UUIDs last to token expiry, family markers to the absolute deadline, and HMAC-keyed rate slots to the next window boundary. Slot lookup uses logarithmic primary-key probes. The rate transaction reserves all applicable slots together, separately from the later account mutation, so failed credentials count. Database errors deny the operation. Some unhandled transaction failures can return 500. A failed commit cannot guarantee durable revocation, so investigate uncertain outcomes.

The default budgets allow up to 4,900 admitted global requests across one window of each action, with up to three rate rows per request. Windows differ in length. This is not a hard table size limit. Expired rows persist until cleanup, session records follow token lifetimes and audit rows accumulate independently. Cleanup rechecks expiry and deletes at most 128 rows per table per admission. The baseline has no expiry index on revoked_tokens. Scans, sorting and waits on the shared PostgreSQL reservation lock can grow despite bounded deletes. Verify PostgreSQL READ COMMITTED behavior, synchronized worker clocks, contention, vacuum and cleanup throughput before release. SQLite writer serialization does not validate PostgreSQL locking.

On rollback, stop mixed-version traffic, rotate the signing key and invalidate outstanding verification and reset records through an approved operational procedure before restoring plaintext-token readers. Otherwise legacy rows could become usable again. Reissue links from the active version. Do not clear the shared revocation table during rollback.

### Automated acceptance

PMS Python CI runs all seven Module 08 suites on main pull requests and pushes with Python 3.12, Node 22 and a locked jsdom installation. The final gate requires Module 08 success independently of the Module 03 evidence result. The combined local Module 08 run passed 130 checks with three warnings. Separate Stage 4 runs above counted the same Starlette warning again. Hosted execution is pending publication.

Real browsers must still verify navigation, history, storage, cross-tab coordination and provider UI. Review recovery timing differences, database audit immutability and local-storage exposure before production. Prior Module 03 position recovery, deferred Module 06 hosted acceptance and Module 07 live acceptance and InfluxDB event-storage reconciliation remain separate.
