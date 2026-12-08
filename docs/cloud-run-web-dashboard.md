# Cloud Run Web Dashboard

> Current release setup: [6 October hardening](production-hardening-2026-10-06.md) and
> [README](../README.md). Older dated observations below are historical; authentication,
> dependencies, runtime extraction and deployment gates have changed.

The production web dashboard is a FastAPI entrypoint exposed through the
`options-roi-web` Cloud Run service.

Colours in charts and tables follow [dashboard-colour-rules.md](dashboard-colour-rules.md).

## Entrypoint

```bash
uvicorn web_dashboard:app --host 0.0.0.0 --port ${PORT:-8080}
```

The service reuses the same IBKR backend context and mobile DTO builders as the
iOS API.

The page shell is served immediately. The heavier portfolio payload is loaded by
the browser from `/api/dashboard`, so a cold Cloud Run instance or slow Firestore
read no longer leaves the browser waiting for the first paint.

The server separates HTTP handling from shared data services:

- `web_dashboard.py`: FastAPI routes, middleware and browser request validation.
- `portfolio_backend/web_auth.py`: authentication, session cookies and login rendering.
- `portfolio_backend/web_data_service.py`: payload caches, history loading and
  the existing Decision Lab provider orchestration.
- `portfolio_backend/context_runtime.py`: shared web/mobile portfolio context,
  source markers, snapshot coordination and refresh. IBKR import-health rules
  live in `portfolio_backend/ibkr/import_health.py`.
- `portfolio_backend/web_dashboard_payloads.py`: IBKR-backed web JSON payload
  assembly, including tables, chart data, mobile DTO reuse, and reconciliation
  notes.
- `portfolio_backend/web_dashboard_templates.py`: browser HTML, CSS, and
  JavaScript assets.

This module separation was [deployed on 2026-09-19](production-deployment-2026-09-19.md).
Routes, configuration, authentication rules and provider selection are unchanged.

Layout rules (2026-11-22 display audit): the template must fit every tab at
360 px without a sideways page scroll. Active-cycle rows stack below 760 px.
Tables with up to four columns fit their container; wider tables keep every
column, scroll sideways and pin the row label (the ticker column, else the
first column; Decision Lab candidate tables pin action, strike and expiry).
Below 1420 px the tabs take their own row and only that row stays pinned while
the page scrolls; a fade and an arrow show when more tabs are off-screen. On
phones tables scroll with the page and a copy of the column headings is held
under the tab row. Sorted columns carry an arrow and `aria-sort`, and a redraw
keeps keyboard focus and each table's scroll position. Errors are shown in the
page, not in browser pop-ups.

The dashboard uses the shared mobile snapshot semantics for unrealized P&L:
open ITM put assignment gaps are included in option unrealized exposure, held
stock unrealized includes only shares currently owned, and the Dashboard current
month block shows cash required to take assignment of all currently ITM puts.
IBKR available cash is not displayed until the import explicitly stores account
cash balances.

Active and future option-cycle projections are shared with the mobile payload.
They add realized cycle P&L, open premium for options expiring in the cycle,
ITM put assignment P&L, and ITM covered-call stock P&L that would be realized
by assignment in that same expiry cycle. They do not add broad current held-stock
unrealized P&L for OTM calls or unrelated holdings.

Manual refresh is source-aware and Firestore-backed. The server first checks the
latest successful IBKR import marker. If the marker is unchanged, it restores
the persisted base accounting pipeline from Firestore `pipeline_snapshots` and
refreshes current prices from that base. If the marker changed or no valid base
snapshot exists, the server rebuilds the full accounting pipeline and stores a
new base pipeline snapshot. The app no longer persists or reuses full
price-refreshed contexts because those could hide stale IBKR imports across web
and iOS clients.

The source marker also includes IBKR import health. A failed/deferred import run
is surfaced as an actionable issue until a later successful import covers the
same statement date. If Cloud Run cannot even start the import container, the
apps still flag stale data when the latest successful import `to_date` is older
than `IBKR_IMPORT_STALE_DAYS` (default 3).

## Required Runtime Config

Environment variables:

```text
OPTIONS_DATA_SOURCE=ibkr
IBKR_REPORT_SOURCE=firestore
FIRESTORE_PROJECT_ID=options-performance-dashboard
IBKR_FLEX_QUERY_ID=1504277
PIPELINE_SNAPSHOT_STORE=auto
WEB_DASHBOARD_AUTH=1
WEB_DASHBOARD_DATA_CACHE_SECONDS=0
IBKR_IMPORT_STALE_DAYS=3
```

Secrets:

```text
WEB_DASHBOARD_COOKIE_SECRET=options-roi-web-cookie-secret:1
```

Production requires Google sign-in and an email allowlist. The cookie signing
secret must contain at least 32 characters and be generated randomly. Password
login is disabled on Cloud Run, including previously issued password sessions.

`WEB_DASHBOARD_DATA_CACHE_SECONDS` controls an optional in-process dashboard
JSON cache. The production default is `0`: Firestore snapshots are the shared
state layer, and process-local memory is not required for correctness.

`PIPELINE_SNAPSHOT_STORE=auto` uses Firestore on Cloud Run. Set it to `off` only
for emergency troubleshooting; doing so disables shared base snapshots and can
reintroduce slow full rebuild fallback behavior.

## Browser Authentication

Production uses Google Sign-In. Sessions are signed with an HTTP-only, Secure
cookie and default to 90 days. Password login is available only locally.

Google Sign-In environment variables:

```text
WEB_GOOGLE_CLIENT_ID=<web-oauth-client-id>.apps.googleusercontent.com
WEB_AUTH_ALLOWED_EMAILS=<allowed-google-email-1>,<allowed-google-email-2>
WEB_SESSION_DAYS=90
```

`WEB_PASSWORD_FALLBACK_VISIBLE` only controls the local development UI and cannot
enable production password access. Production recovery requires repairing Google
configuration or rolling back to a verified revision through Cloud Run IAM.

The login page uses a first-party redirect link to `/auth/google/start`, which
then redirects to Google OAuth. This avoids embedded-browser iframe issues with
the Google Identity Services button while preserving the same OAuth client and
backend allowlist checks.

The Google OAuth client should be configured with these authorized JavaScript origins:

```text
https://options-roi-web-595990983720.europe-west6.run.app
https://options-roi-web-htdlrf6zjq-oa.a.run.app
```

If the OAuth setup asks for redirect/login URIs, add:

```text
https://options-roi-web-595990983720.europe-west6.run.app/auth/google
https://options-roi-web-htdlrf6zjq-oa.a.run.app/auth/google
```

Do not remove `WEB_DASHBOARD_PASSWORD` unless `WEB_DASHBOARD_COOKIE_SECRET` is configured; Google client IDs are public and must not be used as cookie secrets.

## Smoke Test

```bash
python scripts/web_dashboard_smoke.py \
  --base-url https://<cloud-run-url> \
  --password-file /Users/emzar/.options_roi_web_password \
  --timeout 120
```

Expected result:

```text
web_dashboard_smoke ok source=ibkr_flex rows=<n> actionable_issues=0 import_to_date=<YYYYMMDD>
```

## Deployment

`cloudbuild.yaml` documents the production build shape: build the shared backend
image once and deploy the same image to both production services:

- `options-roi-mobile-api`, using the Dockerfile default command
  `uvicorn mobile_api:app`;
- `options-roi-web`, preserving its Cloud Run command override
  `uvicorn web_dashboard:app`.

The build tags the image with both the commit SHA and `latest`. Each run tries
to pull the previous `latest` image and uses it as a Docker layer cache, so code
only changes do not need to reinstall unchanged Python dependencies.

The Cloud Build trigger reads this repository `cloudbuild.yaml` on `main`. This
keeps mobile and web on the same backend commit and avoids the earlier manual
web update step.

The same build also updates Cloud Run Job `ibkr-flex-import` to the newly built
image. This is required because Artifact Registry cleanup can delete older image
tags; a job pinned to an old image can fail before the importer starts and
therefore cannot write a normal failed import record.

## Rollback

The web dashboard is deployed as its own Cloud Run service. Rolling it back does
not affect:

- `options-roi-mobile-api`
- iOS app configuration
