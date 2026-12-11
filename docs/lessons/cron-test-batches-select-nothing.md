---
id: cron-test-batches-select-nothing
title: >-
  The cron's api test batches used a bare `api_*` in the selector, which dbt reads
  as an FQN pattern that no node matches, so every api batch selected nothing,
  exited 0 and reported PASS
status: observed
scope: >-
  scripts/run_dbt_observability.sh build_test_batches (DBT_TEST_SCOPE=preview_subset,
  the production cron's default via cron_preview.sh); any dbt selector that intersects a
  method-less wildcard with other criteria; any orchestration step that counts an
  empty `dbt test` as a pass
symptom: >-
  the nightly run summary shows every `dbt-test:path:models/<dir>/marts,api_*` step as
  PASS while each step logs "The selection criterion '...' does not match any enabled
  nodes" and runs zero tests; the api marts read by the API and the dashboard are
  never tested, and nothing alerts
last_verified: 2026-12-10
evidence:
  - 'eacb17c9 (2026-04-15, "minimize test for daily cron"): added the preview_subset scope with test_batches+=("tag:production,path:${rel_dir},api_*") and made cron_preview.sh default to DBT_TEST_SCOPE=preview_subset'
  - 'dbt-core 1.9.4 (the image version): selector_spec.py default_method picks FQN for a value with no method and no "/"; selector_methods.py is_selected_node fnmatches the dotted fqn from the first wildcard part, with and without the project name (QualifiedNameSelectorMethod.node_is_match), so `api_*` never matches gnosis_dbt.<dir>.marts.api_x; 0 of 3,793 nodes in the a4243eb5 manifest match it'
  - 'cron logs, dbt-cerebro-cron-29948040 (2026-12-10): 36 "does not match any enabled nodes" lines, one per api batch, and 36 dbt-test:path:...,api_*=PASS in "Run complete. Results"; the same on every run back to 2026-11-11, the oldest the 30-day log retention keeps'
  - 'image pin of 2026-04-23 (deploy repo 55a4698): the preview stack, which ran cron_preview.sh and became today''s production cron, moved to 7d8e9b5, the first image containing eacb17c9 (the previous pin, cd71801, did not)'
  - 'published manifest 2026-12-04 (a4243eb5): 699 tests hang off 294 of the 534 production api models outside crawlers_data/contracts; 456 are Elementary tests the batches exclude by test_name anyway, so 243 tests (201 not_null, 32 unique, 5 unique_combination_of_columns, 4 accepted_values, 1 singular) on 179 models never ran'
  - 'the older batch list (cd71801, still the full scope today) names models/execution/staging, intermediate and marts, which hold no file (execution is laid out per module), so execution tests never ran under it either'
  - 'pre-flight 2026-12-10 13:22 UTC, one-off Job dbt-manual-1796908962 (image a4243eb) with tag:production,path:models/**/marts/api_* plus the Elementary exclusion: 246 tests in 19s, PASS 243, ERROR 3 (not_null on a date column that api_p2p_clients_latest and api_p2p_visits_latest never output, Code 47; contracts_live_tables_freshness on an empty Balancer V3 live table)'
  - 'fix in tree, pending deploy: path:${rel_dir}/api_* in build_test_batches; api_p2p_clients_latest and api_p2p_visits_latest now output the as-of date that their schema.yml, the api-tags convention (no_as_of_date) and the daily_spine_to_* relationships already declared; Balancer V3 dropped from tests/contracts_live_tables_freshness.sql'
---

## Symptom
Every `dbt-test:path:models/<dir>/marts,api_*` step in the nightly summary says PASS,
yet each one logs `The selection criterion 'tag:production,path:<dir>,api_*' does not
match any enabled nodes` and runs nothing. The api marts that the API and the dashboard
read go untested for months, and no alert fires, because an empty `dbt test` exits 0.

## Root cause
In a selector, a value with no `method:` prefix and no `/` is an FQN pattern. With a
wildcard, dbt fnmatches the whole dotted FQN (`gnosis_dbt.bridges.marts.api_x`, or the
same without the project name), never the bare model name, so `api_*` matches no node.
The commas make the batch an intersection, and one empty member empties all of it.
`run_step` records any exit 0 as PASS, so the empty batch reads as a pass.

## Forbidden action
Do not read a `dbt-test:<batch>=PASS` line as "tested": check that the step printed
`Done. PASS=N ... TOTAL=N` with N > 0. Do not put a method-less name glob in a selector
to mean "models named like this"; use `path:<dir>/api_*` (the path method globs files
from the project root).

## Detection
Grep the cron log for `does not match any enabled nodes`. After the fix, expect exactly
4 such lines, for the folders that hold `api_*.sql` files but no enabled production api
model: `execution/hopr`, `celo/gpay` (both archived), `execution/dao_treasury` and
`execution/state`. Any other folder in that list has lost its tests.

## Safe remediation
Fix the selector, then run the batches once by hand before deploying: clone the cron
into a one-off Job (the deploy repo's runbook for one-off dbt Jobs) running
`dbt test --select "tag:production,path:models/**/marts/api_*"` plus the Elementary
exclusion, and fix or retire whatever fails, so the first nightly run does not turn
`dbt-step-failed` red on tests nobody has looked at in months.

## Ground truth
`dbt ls --resource-type test --select "<batch selector>"` (or the `N of M` counter in the
step's log) shows what a batch really runs; the manifest's test nodes attached to the
production api models show what it should run.

## Enforcement
None yet. Candidate: run the test batches with
`--warn-error-options '{"error": ["NoNodesForSelectionCriteria"]}'`, so an empty batch
fails instead of passing. It needs the batch list built from the enabled production
models in the run's manifest first; built from files on disk, the 4 folders above
would fail every night.
