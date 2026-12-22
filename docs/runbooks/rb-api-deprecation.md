# Runbook: customer-service v1 deprecation and v2

`customer-service` has two API versions (spec §4.2, §4.7, §11, §14):

- `/v1/customers`: the old API. It keeps working. Its email check is still only "non-blank".
- `/v2/customers`: the same endpoints, fields, roles and service calls. Only the email
  check is different.

The lake extractor reads `crm_db` directly for customers. It does not call this API, so
the move to v2 needs no extractor change and no contract change.

## What differs in v2

| Area | v1 | v2 |
|---|---|---|
| Email on `POST /customers` | non-blank only | must match the CUS-002 rule |
| Email on `PATCH /customers/{id}` | non-blank only when present | must match the CUS-002 rule when present |
| Bad email response | — | `400` problem+json, `errors.email` = `must be a valid email address` |
| Stored email | as sent | as sent (upper case is not changed; Silver lower-cases it) |

The v2 rule is the same pattern as data-quality rule CUS-002:
`^[^@\s]+@[^@\s]+\.[^@\s]+$`.

- Spaces are rejected (before, after and inside the address).
- Upper case is accepted and stored as sent.
- `a@b` is rejected, because it has no dot in the domain.
- The error message never repeats the email.
- A customer who already has a bad email (from v1 or the legacy import path) can still be
  read, deleted, and patched on other fields. A patch that sends a new `email` must pass
  the rule.
- v1 still accepts bad emails on purpose. CUS-002 still catches them downstream.

`/v2` needs the same `simulator` API key as `/v1`. Errors are the same problem+json shapes.

## Dates and headers

Every v1 response under `/v1/customers` and `/v1/customers/**` gets three headers. This
includes 200, 204, 400, 404, 401 and 403. The headers are added by a filter that runs
before Spring Security.

| Header | Format | Default |
|---|---|---|
| `Deprecation` | RFC 9745 structured date: `@<unix seconds>` at 00:00 UTC | `@1797811200` (2026-12-21) |
| `Sunset` | RFC 8594 HTTP-date (`IMF-fixdate`) at 00:00 UTC | `Wed, 30 Jun 2027 00:00:00 GMT` |
| `Link` | `<matching /v2 path>; rel="successor-version"` | `</v2/customers/7>; rel="successor-version"` |

- `/v2` responses get no such headers.
- `/v1/policies`, `/v1/payments`, `/v1/claims` and other services get no such headers. They
  have no v2, so their v1 is not deprecated.
- The dates come from configuration in `customer-service/src/main/resources/application.yml`:

  ```yaml
  nexus:
    api:
      deprecation:
        deprecated-date: 2026-12-21
        sunset-date: 2027-06-30
  ```

- **Nothing is switched off at the sunset date.** v1 keeps working until the owner removes
  it.

## Simulator

The simulator sends customer requests to v1 by default. Use `--api-version v2` to send the
customer-service calls to `/v2/customers`. The other services stay on `/v1`.

```bash
uv run python -m generator simulate --api-version v2
uv run python -m generator simulate                      # v1, the default
```

On v2, a bad email (one that fails the CUS-002 pattern) is expected to get a `400`. The
simulator counts it as refused, records no defect (no bad row was stored), and does not
sell a policy. An upper-case or title-case email passes the rule, so v2 accepts it and it
is recorded as a defect as before. If v2 accepts an email that fails the pattern, the
simulator counts it as unexpected.

Normal simulator runs use v1. The `DeprecatedApiVersionInUse` alert is expected then. It
has severity `info` and appears in the Alertmanager UI only.

## How to find who still uses v1

The alert `DeprecatedApiVersionInUse` (severity `info`) fires when customer-service served
any `/v1/customers*` request in the last 15 min. It uses the existing
`http_server_requests_seconds_count` with its `uri` label; no new metric was added.

```promql
sum by (service) (
  increase(http_server_requests_seconds_count{job="spring-boot", service="customer-service", uri=~"/v1/customers.*"}[15m])
) > 0
```

To see which endpoints, add `uri` or `status` to the grouping:

```promql
sum by (uri, status) (
  increase(http_server_requests_seconds_count{job="spring-boot", service="customer-service", uri=~"/v1/customers.*"}[15m])
)
```

Limits of the alert:

- Requests refused with `401` or `403` are not counted: they have no `/v1/customers` `uri`
  label (the security filter stops them before routing).
- The very first request after a service start can be missed: the counter starts at 1 and
  `increase()` needs a change across two samples.

The alert fires for any v1 customer traffic, including the simulator. Check which callers
run before you treat it as a fault.

## How to move to v2

1. Find the callers with the PromQL query above, or check the Alertmanager UI.
2. Change the base path from `/v1/customers` to `/v2/customers`. The request and response
   fields, the `simulator` key and the status codes are the same.
3. Clean the emails the caller sends: remove spaces before and after the address. Upper case
   is fine. Do not repair any other bad email automatically (for example `a@b`): get the
   correct address from the customer, or leave the email out of the patch. Never guess an
   address.
4. Read the `errors.email` field on a `400` to see which field failed. The email itself is
   not in the error.
5. Test the caller against a running service, then watch the alert resolve when no v1
   traffic is left.
6. Switch the simulator to `--api-version v2` to exercise v2 in normal runs.

## Before v1 is removed

All of these must be true:

- The sunset date (default 2027-06-30) has passed, or the owner agrees to remove v1 early.
- No `DeprecatedApiVersionInUse` alert or v1 traffic for a full normal working period after
  the sunset date. Normal simulator runs must use `--api-version v2` during that check, or
  the alert will fire.
- No caller is left on `/v1/customers`: the simulator, any scripts and any external client
  use `/v2/customers`.
- Customers with bad emails are either fixed or accepted as they are; the v2 rule still
  allows reading, patching other fields and deleting them.
- The `contracts/crm/customer-service-v1.yaml` file, its export test and the deprecation
  headers are removed together in one change. The v2 document and v2 test stay.
- `docs/architecture/technical-specification.md` is updated to say v1 is gone.

If the removal does not happen, nothing breaks: v1 stays available and still returns the
headers.

## OpenAPI documents

- v1: `/v3/api-docs.yaml/v1` -> `contracts/crm/customer-service-v1.yaml`
- v2: `/v3/api-docs.yaml/v2` -> `contracts/crm/customer-service-v2.yaml`
- The ungrouped `/v3/api-docs` document is off
  (`springdoc.enable-default-api-docs=false`).
- v1 operations are marked `deprecated: true`. The v1 title, description and operationIds
  (`create`, `get`, `update`, `delete`) did not change.
- The OpenAPI export is written by `CustomerApiIT` and checked by
  `scripts/check_openapi_contracts.py`. It handles several documents per service.

## Checks

Completed checks (2026-12-21):

- `mvnw verify`: 279 tests, 0 failed, 0 skipped; coverage checks met.
- `pytest tests/unit`: 328 passed. Ruff and mypy passed.
- Prometheus rules passed `promtool check` and the `promtool test rules` tests.
- OpenAPI: the only v1 diff was `deprecated: true` on its four operations; the v2
  document was added.
- Live checks in a temporary Compose project passed for v1 and v2 behavior, headers and
  documentation URLs. The v2 simulator run completed 432 actions, refused 5 bad emails
  and had 0 unexpected results. The v1 run completed 493 actions with 0 unexpected
  results.
- `tests/unit/generator/test_email_rule.py` checks that the email pattern is the same in
  all three places.

Not checked: the alert in a running Prometheus. The Python integration tests are run in
CI.

## Live alert evidence (M6, 2026-12-22)

Run in the disposable `edl-chaos` Compose project only (marker `chaos`,
`tests/chaos/test_m6_group1_alerts.py::test_deprecated_api_version_in_use_alert_fires_with_v1_simulator`):

- `generator simulate` ran on v1 (the default) for 45 s at 6 actions/s, with 0 unexpected responses.
  A run longer than the 15 s scrape interval is needed: a counter first scraped at its final value
  gives `increase() = 0` (the limit noted above).
- `DeprecatedApiVersionInUse` fired live in Prometheus with labels
  `alertname=DeprecatedApiVersionInUse, service=customer-service, severity=info`.
- Evidence text (alert name, labels, active time):
  `docs/runbooks/evidence/m6-group1/deprecated-api-version-in-use-alert.txt`.

## Live alert evidence: SourceServiceDown (M6, 2026-12-22)

- `claims-service` was stopped in `edl-chaos` while `customer-service` stayed up.
- `SourceServiceDown` fired live after its 5 min `for` duration with labels
  `alertname=SourceServiceDown, service=claims-service, severity=critical, job=spring-boot,
  instance=claims-service:8084`; it cleared after `claims-service` restarted.
- Evidence text: `docs/runbooks/evidence/m6-group1/source-service-down-alert.txt`.
