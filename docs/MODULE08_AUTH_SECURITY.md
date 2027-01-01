# Module 08 Stage 1 security audit

For the current refresh-family, rate-limiting, and deployment policy, see [Stage 2 session security](MODULE08_SESSION_SECURITY.md).

The existing implementation includes local registration and email confirmation, Google Sign-In, JWT access and refresh, password management, database-backed roles, and admin user management and audit views. The Stage 1 changes retain those components and API response shapes. Module 07 and Module 09 authorization continue to use their existing FastAPI dependencies.

## Google identity and linking

Google Sign-In verifies tokens through Google's library and checks issuer, audience, verified email, and subject. The stored Google subject is the identity key. A matching email cannot create or replace a link. The profile page links an existing local account by submitting its authenticated access token, current password, and a verified Google identity for the same email. Both identities must be verified. Duplicate subject and email constraints protect simultaneous registration and linking. Existing Google accounts continue to sign in by their stored subject, including when the provider changes the displayed email.

No historical links were rewritten. Existing links created by the old email-based policy need operator review where their provenance is uncertain. See [Google's guidance for server-side token verification](https://developers.google.com/identity/gsi/web/guides/verify-google-id-token).

## Passwords, sessions, and audit

Only an account without a local password can use the initial set-password endpoint, and it must be Google-only. Local changes require the current password. New passwords must meet the configured rules and fit bcrypt's 72-byte limit. Affected users of older overlong passwords can use the reset flow.

Email verification and password reset store digests in the existing token columns. New reset requests invalidate earlier links for the same account. Password mutations, token consumption, and their audit rows are committed together. Public recovery responses use the same status and text for unknown or ineligible accounts. Session logs and mail fallback omit credentials and link contents. SMTP uses certificate-verified STARTTLS. The browser sends verification tokens in a POST body. The compatibility GET route remains available, and the API's Uvicorn access logger removes its query string. Any external proxy or static site must independently avoid recording login and recovery secrets.

PMS JWTs require signed access or refresh claims and a credential stamp bound to the current password hash. Session validation rejects disabled users, revoked identifiers, expired tokens, and stale credential stamps. Password set, change, and reset invalidate prior access and refresh tokens. A successful refresh consumes its prior token exactly once through the existing revocation table. The final implementation revokes the authenticated session family on logout or confirmed refresh replay. The optional legacy logout body does not choose the family. Other independent sign-ins survive logout. See Stage 2 for expiry cleanup.

Role checks use the live database role. The admin role mutation serializes changes, rechecks the acting admin under the write lock, rejects self-role changes, and preserves an active admin. The audit route stays admin-only. Role change audit entries identify the acting admin and the target. The admin page escapes names, email addresses, and audit details before rendering.

## Deployment and validation

No schema migration is required. Deploy API workers together because legacy JWTs without a credential stamp and preexisting raw recovery links are invalidated by the new contract. Sign in again, and resend an outstanding verification or reset link. Compose passes APP_ENV to the backend and defaults to production. Production rejects the bundled JWT placeholder, a blank secret, and secrets shorter than 32 bytes. Supply a high-entropy secret through the existing deployment configuration. No credential was created or changed by this audit.

Focused tests use temporary SQLite databases, mocked mail delivery, fake Google identity responses, and actual FastAPI routes and authorization dependencies. They do not establish behavior against live Google, SMTP, a reverse proxy, or PostgreSQL. Recovery response timing and rate limits, refresh-family management, and moving browser tokens out of local storage remain separate work. See the [OWASP recovery guidance](https://cheatsheetseries.owasp.org/cheatsheets/Forgot_Password_Cheat_Sheet.html).