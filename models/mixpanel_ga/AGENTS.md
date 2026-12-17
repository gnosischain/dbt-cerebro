# models/mixpanel_ga/ — scoped guide

> **ARCHIVED 2026-12-14.** Every model in this tree, the `mixpanel_ga` source and the four
> seeds only it reads are disabled in `dbt_project.yml`, together with the 18 models built on
> it under `models/execution/gnosis_app/` and `models/execution/gnosis_app_gt/` (campaign
> attribution, journeys, funnel and GA-linked cards). The Mixpanel data ends on 2026-11-30
> and its ingestion is suspended. dbt does not drop disabled models, so the tables stay in
> the warehouse as they were at the last run.
>
> Keep these files. A disabled model keeps its tags and meta in the manifest's `disabled`
> section, and that is where the MCP finds the internal-only tables to keep them off raw
> SQL (`tests/test_mixpanel_privacy.py` checks both sections). Delete a model file only in
> the same change that drops its table.
>
> To revive: resume the ingestion and let it backfill from 2026-12-01 first. Then revert the
> commit that added this note; it also restores `semantic/authoring/mixpanel_ga/`, the
> allowlist entries and the `mixpanel_ga` doc-coverage floor. A stop longer than the
> incremental runner's slice limit gets the first run REFUSED, so catch up the heavy models
> with `scripts/full_refresh/refresh.py` (root AGENTS.md, "Refresh levers"). The rest of
> this guide describes the tree as it was and applies again after that.

Mixpanel product-analytics data for the Gnosis App. PRIVACY IS THE DESIGN
CONSTRAINT of this directory. Read with root AGENTS.md.

## Privacy boundary (non-negotiable)

- Every model here inherits `privacy:mixpanel_ga` tagging and
  `meta.api.exclude_from_api: true` from dbt_project.yml — NO model in this
  tree is ever served by the Cerebro API.
- **Never add an `api:` tag here** — `tests/test_mixpanel_privacy.py` fails the
  build if one appears (it runs in `scripts/checks/run_all.py`).
- MCP exposure is two-tier: aggregate-only views may be reachable; per-user
  grain and cross-domain joins are blocked at the semantic registry
  (`quality_tier: blocked`) and sensitive views opt out per-model with
  `meta.expose_to_mcp: false` in schema.yml. Preserve those opt-outs; the
  agent-context public artifact also drops these models.
- Identifiers are pseudonymized with the `CEREBRO_PII_SALT` env salt — never
  materialize a raw user identifier into a model other agents/apps can read,
  and never join salted ids back to on-chain addresses in an exposed model.

## Write path

- The daily models are staged (`meta.full_refresh`) monthly-partitioned
  incrementals — staged models must use the append-if-`start_month` strategy
  expression (staged-insert-overwrite-wipe; gate-enforced for new models).

## Validation

- `python scripts/checks/run_all.py` (includes the privacy pytest) and
  `dbt test -s tag:mixpanel_ga`.
