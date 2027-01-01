# Module 08 session security and abuse prevention

## Session lifecycle

Stage 1 rotated refresh tokens once and bound sessions to a password stamp. A consumed token was rejected, but a replay could leave its successor usable, and successive rotations extended the original session.

An authenticated login now creates a random family ID and an absolute deadline shared by both token types. The default absolute lifetime is seven days. The access token expires after 30 minutes, and an unused refresh token expires after seven days by default. Both lifetimes are capped at the fixed family deadline.

- Each refresh rotates the token once under a transaction lock on the user row. The consumed token identifier is kept through its own expiration.
- An otherwise valid consumed refresh token is evidence of replay. The service records a family revocation through the absolute deadline and commits a security audit entry. Both access and refresh tokens from that family are then rejected. Concurrent uncoordinated submissions produce one successor at most, and the replay revokes it.
- The original access token can log out its family even after its refresh token rotated. An optional legacy refresh body cannot select another family. Other sessions remain independent.
- Setting, changing, or resetting the password invalidates all previous families through the credential stamp. Disabled users are denied and role checks read the current database role.
- Expired, unsigned, malformed, and wrong-type tokens cannot revoke a family. Rate-limited requests are rejected before the relevant credential checks.

The browser holds the pair in one local-storage entry. It coalesces refresh calls within a tab and uses Web Locks to serialize rotation across tabs on browsers with that API. When another tab finishes rotation first, waiting tabs use the replacement pair. A temporary throttle or backend error does not clear the local pair. Browsers without Web Locks only coordinate within one tab. If a refresh commits but its response is lost, a later use of the consumed token revokes that family and the user must sign in again. Local-storage bearer tokens still depend on protection against script injection.

## Rate limits

Limits use fixed UTC windows across workers. All requests admitted to a bucket count, including unsuccessful ones. Login uses both the peer and a blinded normalized email. Registration and recovery requests also count the email independently of account existence. Google sign-in charges the peer before calling the identity verifier and the account after verification. Refresh charges the peer before JWT verification and the signed subject after verification. Verification and reset use a blinded link identifier and a peer budget. Link issuance is independently limited per email.

| Environment key | Window seconds | Peer | Account or link | Global |
| --- | ---: | ---: | ---: | ---: |
| AUTH_RATE_LOGIN | 300 | 30 | 10 | 1000 |
| AUTH_RATE_REGISTER | 900 | 10 | 4 | 300 |
| AUTH_RATE_GOOGLE | 300 | 20 | 8 | 500 |
| AUTH_RATE_FORGOT_PASSWORD | 900 | 15 | 3 | 300 |
| AUTH_RATE_RESET_PASSWORD | 900 | 25 | 8 | 500 |
| AUTH_RATE_RESEND_VERIFICATION | 900 | 15 | 3 | 300 |
| AUTH_RATE_VERIFY_EMAIL | 900 | 25 | 8 | 500 |
| AUTH_RATE_REFRESH | 60 | 90 | 30 | 1500 |

Configure each key as seconds,peer,account,global. Limits return HTTP 429 with the delay in seconds in Retry-After. They expire automatically. The global cap also bounds marker creation when callers vary account names. Fixed windows allow a burst across a boundary, and peer limits can affect clients sharing a NAT. IPv4-mapped addresses use the IPv4 bucket and IPv6 peers use a /64. Public recovery uses the same response text and status for missing and ineligible accounts. The login handler runs bcrypt for missing and Google-only accounts as well. Database and network timings can still differ. Auth validation responses omit submitted values, and mail and audit output omit recovery secrets.

PostgreSQL serializes each short reservation transaction using an advisory lock. SQLite tests use its database write lock. A failed reservation rolls back and returns 503 before password verification, external identity verification, or mail delivery. The application reads the ASGI peer address and never parses forwarding headers itself. Uvicorn in the backend image defaults to trusting no forwarding peers. If a reverse proxy is used, set FORWARDED_ALLOW_IPS to the exact proxy addresses or narrow CIDRs, ensure the proxy sanitizes forwarded headers, and block direct access to the backend port. For custom Uvicorn launches, pass the same explicit allowlist or disable proxy headers.

## Persistence and cleanup

The existing revoked_tokens table already stores a string key and an expiry. Plain UUID keys remain consumed refresh IDs. Family revocations use family-prefixed keys, and per-window quota reservations use limit-prefixed keys. The namespaces do not overlap. No table, column, migration, or external service is required.

Traffic-driven cleanup deletes at most 128 expired rows per table per reservation. Operators can run one bounded batch with python -m app.auth_controls --batch 250 from the backend environment. Repeat as needed, or schedule it through the deployment's existing scheduler during low traffic. The command returns nonzero on a database error and rolls back the batch. Cleanup covers expired revocations, family markers, quotas, email verification links and reset links. Unexpired rows, including consumed tokens still needed for enforcement, remain intact. Audit history is excluded. PostgreSQL advisory lock and cleanup performance were not load-tested. Monitor table growth, cleanup duration, and PostgreSQL vacuum under real traffic. All workers should share synchronized clocks and the same policy configuration.

## Historical Google links

Use a read-only report in an authorized environment to select user IDs from audit records where event is google_account_linked and timestamp is before the verified deployment cutoff for Stage 1. Reconcile only those IDs against accounts with a stored Google subject and provider BOTH. An example query is:

```sql
SELECT DISTINCT u.id
FROM users AS u
JOIN audit_logs AS a ON a.user_id = u.id
WHERE a.event = 'google_account_linked'
  AND a.timestamp < :stage1_cutoff_utc
  AND u.auth_provider = 'BOTH'
  AND u.google_id IS NOT NULL;
```

Treat this as a review queue. Audit history may be incomplete, and a row is not proof of a bad link. If needed, review other legacy BOTH accounts separately with authorized operators. Confirm ownership using the preexisting local method or independently established recovery evidence, then verify the intended Google subject in a fresh authenticated flow. Preserve audit evidence and escalate conflicting subjects to manual ownership review. Never replace a subject or merge accounts based on email alone. Any unlinking, disabling, or replacement requires a separately approved operator action. No production users were queried or changed for this audit.

## Deployment and verification

1. Configure the existing high-entropy JWT secret, HTTPS FRONTEND_URL, and either explicit HTTPS ALLOWED_ORIGINS or the derived frontend origin. Browser bearer auth uses no credentialed CORS. Terminate TLS at the trusted edge and preserve certificate-verified SMTP STARTTLS where mail is enabled. Set PMS_API_BASE on deployed pages to the HTTPS endpoint. The inline loopback URLs are development defaults.
2. Deploy workers together. Stage 1 tokens without a family claim require a fresh sign-in. Stage 1 recovery link digests remain compatible until their normal expiry.
3. Set ACCESS_TOKEN_EXPIRE_MINUTES, REFRESH_TOKEN_EXPIRE_DAYS, SESSION_MAX_AGE_DAYS, and optional policy overrides consistently. Roll out trusted proxy settings and rate-limit budgets together with the backend. Retain audit logs and arrange periodic bounded cleanup for quiet deployments.
4. Verify production through an authorized deployment plan. This stage used SQLite, mocked Google and email, deterministic clocks, and simulated browser tabs. It did not exercise PostgreSQL concurrency, external providers, or a live TLS/proxy deployment. Apply ingress request-size limits and edge abuse controls as defense in depth.

See [OAuth 2.0 Security Best Current Practice](https://www.rfc-editor.org/rfc/rfc9700.html#name-refresh-token-protection), [OWASP authentication guidance](https://cheatsheetseries.owasp.org/cheatsheets/Authentication_Cheat_Sheet.html), and [Uvicorn proxy settings](https://www.uvicorn.org/settings/).