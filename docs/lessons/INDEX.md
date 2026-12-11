# Lessons index

Mistake classes this repo has already paid for. Each record carries a status —
`observed` (seen, no safeguard) → `remediated` (instance fixed, recurrence possible) →
`enforced` (a gate/test/code fix prevents recurrence) — plus evidence refs and the safe
remediation lever. **Status describes the DEPLOYED state**: production runs the
CI-built image from merged main, so a fix that only exists in the working tree is at
most `observed` with a "fix pending deploy" note — it re-arms in production nightly
until merged (learned the hard way; see sparse-zero-row-stale-survival's evidence).
**Check here before diagnosing a data-quality symptom or running any
refresh/backfill.** New lesson? Use the `/incident` command (evidence required).

## Wipes and data loss

- [staged-insert-overwrite-wipe](staged-insert-overwrite-wipe.md) `enforced` — any run
  window narrower than the partition on an insert_overwrite model REPLACEs the whole
  partition; staged models must use append-if-start_month.
- [stage-vars-scope-illusion](stage-vars-scope-illusion.md) `enforced` — a
  meta.full_refresh stage var only scopes a run if the model SQL reads it; inert it
  duplicates every other token, honoured on insert_overwrite it wipes them.
- [wide-delete-insert-wipe](wide-delete-insert-wipe.md) `enforced` — a failed
  delete+insert keeps deleting in the background after dbt errors; reprocess per slice.
- [delete-insert-unbounded-delete-timeout](delete-insert-unbounded-delete-timeout.md)
  `observed` — the adapter's unbounded delete-set on a wide table finishes server-side
  but the idle connection drops, dbt times out and the INSERT never runs (token chain
  froze 4 days, 2026-09-07); bound the DELETE with incremental_predicates. Fix in
  tree, pending deploy.
- [table-mat-batch-vars-truncation](table-mat-batch-vars-truncation.md) `observed` —
  batched refreshes truncate table-materialized month-var models to the last batch.

## Incremental / backfill correctness

- [decode-watermark-late-logs](decode-watermark-late-logs.md) `remediated` — append
  decode watermarks drop backfilled logs forever; recover with gap_window_refresh.py.
- [decode-arms-evaluated-for-every-param](decode-arms-evaluated-for-every-param.md)
  `observed` — decode_calls evaluates every per-type arm for every param, so garbage
  offset words overflow substring (Code 69) and freeze the slice; clamp every
  offset/length read to the calldata length. Fix in tree, pending deploy.
- [runner-refusal-invisible](runner-refusal-invisible.md) `observed` — a stage the
  microbatch runner refuses (gap > --max-slices-per-stage) or whose watermark read
  fails leaves only a stderr line and exit 0, so unexecuted models look green; now
  recorded as runner-*.json and dbt_model_status{status="refused"}. Fix in tree,
  pending deploy.
- [backfill-order-cumulative](backfill-order-cumulative.md) `observed` — downstreams
  reading `{{ this }}` need history backfilled first, chronologically.
- [late-start-mis-staging](late-start-mis-staging.md) `remediated` — a stage start_date
  later than real first activity silently truncates history.
- [duplicate-seed-drift](duplicate-seed-drift.md) `remediated` — a duplicate seed row in
  an append chain carries a constant error forward every day.
- [append-over-populated-duplicates](append-over-populated-duplicates.md) `remediated` —
  scoped append over populated months exactly doubles the data.
- [never-seeded-incremental](never-seeded-incremental.md) `remediated` — an incremental
  created before its input existed stays at 0 rows forever; seed with --full-refresh.
- [global-frontier-carry-forward](global-frontier-carry-forward.md) `enforced` — shared
  max(date) frontiers drop thin series; anchor carry-forward per entity.
- [refresh-state-collision](refresh-state-collision.md) `enforced` — run state is
  identity-keyed under target/refresh_state/; refresh.py refuses overlapping starts.
- [frontier-day-incomplete-inputs](frontier-day-incomplete-inputs.md) `remediated` — a
  cumulative chain that builds the frontier day before its inputs settle freezes the
  hole; upstreams self-heal, the cumulative layer never revisits the day. Recurred
  2026-08-23 (4,370 unapplied deltas); gate now in tree
  (dq_daily_balances_delta_reconciliation); canonical chain frozen at the 2026-09 census
  cutover and the gate retired with it — the price-join layer stays in scope.
- [microbatch-state-skips-data-holes](microbatch-state-skips-data-holes.md) `observed` —
  an unscoped `apply_monthly_incremental_filter` (no filters_sql=range_sql) watermarks
  off the global frontier, so later-band slices insert 0 rows "successfully" and the
  state watermark skips the hole forever; partial coverage then biases every downstream
  aggregate (negative network APY). Model fix + coverage test + runner heal pending deploy.
- [refill-append-aggregator-inflation](refill-append-aggregator-inflation.md)
  `remediated` — an aggregator run in the same dbt invocation as its source's append
  reads 2x live RMT rows and bakes doubled values that row-level dup checks miss.
- [sparse-zero-row-stale-survival](sparse-zero-row-stale-survival.md) `enforced`
  — a sparse table that drops zero rows can never overwrite a stale key with "zero";
  spend-to-zero keys survive every reprocess and inflate apparent supply. Tombstone
  fix + dq_daily_balance_conservation DEPLOYED 2026-07-18 (image b930150); 19-token
  pre-deploy backlog re-cleaned 2026-07-19 (conservation 0 all July days, dq suite
  8 PASS/0 WARN). Detection: dq_daily_balance_conservation — retired with the chain at
  the 2026-09 census cutover (class structurally absent in the census successor).

## ClickHouse platform

- [ch-overcommit-victim](ch-overcommit-victim.md) `remediated` — Code 241 citing the
  server "(total)" cap = you're the victim of saturation, not a fat query.
- [ch-partition-cap](ch-partition-cap.md) `remediated` — >100 partitions/INSERT fails
  (252), Cloud blocks raising it (452); never year-partition an insert_overwrite model.
- [ch-qualified-column-leak](ch-qualified-column-leak.md) `remediated` — an unaliased
  ambiguous column ships as `a.total_vp`; build is green, consumers get Code 47. Sweep
  system.columns for `%.%`; no gate possible (catalog has no model nodes).
- [ch-alias-shadows-where](ch-alias-shadows-where.md) `remediated` — output aliases
  shadow source columns in same-level WHERE; isolate/relabel in another scope.
- [ch-left-join-nulls](ch-left-join-nulls.md) `remediated` — LEFT JOIN misses return
  defaults not NULLs; pre_hook SET join_use_nulls = 1 (convention; intent isn't
  statically gateable).
- [decoder-watermark-literals](decoder-watermark-literals.md) `enforced` — scalar
  subquery watermarks can't prune partitions; the decode macros embed literals.

## Pipeline / sources

- [frozen-upstream-behind-fresh-ingest](frozen-upstream-behind-fresh-ingest.md)
  `observed` — Ember's file froze at 2026-06 while every full reload stayed green; the
  load-time alert and `freshness: null` hid it for 4+ months and every ESG mart stopped
  at 2026-06-30. Measure freshness on the data date. Fix in tree, pending deploy.
- [adjustment-on-measured-series](adjustment-on-measured-series.md) `observed` — the
  ESG ensemble multiplied Ember's monthly intensity, which already carries the season,
  by continent "seasonal factors" (Europe x1.18 in winter): the season counted twice and
  published CO2 ran +16.6% in Dec-Feb. Use the source value as published. Fix in tree,
  pending deploy.
- [old-token-burned-supply-overstatement](old-token-burned-supply-overstatement.md)
  `observed` — pre-2018-style tokens (mainnet GNO) never decrement totalSupply();
  transfers to 0x0 accumulate at the zero address (~3.15M GNO), so a raw totalSupply()
  read overstates effective supply — subtract balanceOf(0x0)/balanceOf(0xdEaD). Fix in
  tree (WL-036 splice), pending merge.
- [raw-logs-ingestion-holes](raw-logs-ingestion-holes.md) `observed` — execution.logs
  can have block holes below dbt; no dbt lever fixes them. May/June 2026 instances
  recovered end-to-end; the 2026-07-08 instance is raw-backfilled but decode
  recovery is pending (below-watermark — needs gap_window_refresh.py).
- [event-struct-array-decode-unreliable](event-struct-array-decode-unreliable.md)
  `observed` — a decoded event `tuple[]` (Balancer V3 tokenConfig) mis-decodes inner
  tokens to 0x0, emits bogus addresses, and misplaces real ones; derive positional
  token maps from an independent source (address-sorted swap tokens == Vault order).
- [unpriced-wrapper-token](unpriced-wrapper-token.md) `remediated` — every new
  wrapper/vault token needs a price path or it reads $0 everywhere.
- [circular-completeness-proof](circular-completeness-proof.md) `remediated` — proving an
  anchored population complete using its own anchor always returns 100%; a second Celo
  GP settlement bridge (~13% of cards, ~34% of transfers, front-loaded) stayed invisible
  for months. Enumerate from the entity side. Anchor set now seeded; population verified
  against GP's own decoded charge record (5,165 = 5,165), not against itself.
- [derived-seed-regen-unsafe](derived-seed-regen-unsafe.md) `remediated` — running the
  documented "regenerate the signature seeds" command corrupted every topic0 (hex prefix
  sliced by position, broken by the web3 v7 upgrade) and would have deleted 24 in-use
  rows whose ABIs had left the store. Both silent. Set-diff against HEAD and require
  REMOVED == 0 before committing any regenerated seed.
- [stale-seed-deploy-silent-decode-halt](stale-seed-deploy-silent-decode-halt.md)
  `remediated` — a manual dbt seed from a stale checkout reverted `chain` to '' on
  event_signatures/contracts_abi; every decode_logs model then appended ZERO rows,
  all green, mimicking a date-cap. Verify row count + chain distribution after any
  seed deploy; seeds batch added to scheduled tests (pending deploy).
- [oracle-aggregator-rotation-silent-halt](oracle-aggregator-rotation-silent-halt.md)
  `observed` — Chainlink rotated every Gnosis aggregator 2026-08-06/07; the decode's
  hardcoded address list went dry for 25 days while decode + downstreams ran green
  (calendar forward-fill + price-hub demotion masked it). Register ABIs BEFORE running
  a decode with new addresses. Fix in tree, pending deploy.
- [event-field-can-lie](event-field-can-lie.md) `remediated` — a contract emitted the wrong
  token on every one of its 1,752 charge events, consistently enough to look like a
  contract that only handled one token. Decoding succeeded, the address was valid, and
  contract-level value conservation still balanced. Ground-truth a decoded field against
  the token's own Transfer logs, and check conservation at the grain you intend to publish.
- [classifier-unsafe-default](classifier-unsafe-default.md) `remediated` — the ipinfo
  org classifier's ELSE branch defaulted every unknown provider to residential; blast
  radius measured via int_hopr_nodes. Unknown must be explicit ('Unknown'), never a
  guessed default. (Entry added during the #56 split — the lesson file existed on the
  branch but was missing from this index.)
- [stale-snapshot-caveat](stale-snapshot-caveat.md) `observed` — argMax "latest" marts
  silently serve the last ingested (possibly partial) day; check max(date) first.
- [elementary-artifact-upload-tax](elementary-artifact-upload-tax.md) `enforced` —
  Elementary artifact autoupload is disabled globally, refreshed once per run.
- [vendor-published-view-config-hash-gate](vendor-published-view-config-hash-gate.md) `remediated` —
  a service's "published" view gated on the target's current config hash
  hid 2,207 days of GNO supply after an indexer config-model change; dbt now selects the
  published attempt over the base tables (PR #77, deployed 2026-09-09).
- [cron-test-batches-select-nothing](cron-test-batches-select-nothing.md) `observed` —
  the cron's `tag:production,path:<dir>,api_*` test batches matched nothing since
  2026-04 (a bare `api_*` is an FQN pattern, never the model name), exited 0 and read
  as PASS, so 243 api tests never ran; use `path:<dir>/api_*`. Fix in tree, pending
  deploy.


## Process / registry

- [semantic-retirement-gate](semantic-retirement-gate.md) `enforced` — retiring/renaming
  a model with metrics on it breaks the strict CI registry gate; grep semantic/ first.
- [model-deletion-gate-false-block](model-deletion-gate-false-block.md) `enforced` —
  deleting/renaming a model tripped agent-context-check's unknown-model block (deleted
  files aren't in the manifest); deletions now report, never block. Full tier only —
  validate model add/delete/rename with `run_all.py --base-ref <CI base>`, not `--fast`.
- [docs-catalog-zero-nodes](docs-catalog-zero-nodes.md) `observed` — catalog.json has 0
  model nodes on dbt-clickhouse; expected, don't chase.

## Playbooks & primers

- [balance-diagnosis-playbook](balance-diagnosis-playbook.md) — Int256 not Float64,
  bare-hex topics, block↔date via execution.blocks, verify against the chain.
- [ch-merge-semantics-primer](ch-merge-semantics-primer.md) `primer` — why the engine
  zoo exists (merge-time collision policies), the three duplication traps, and why the
  repo's write conventions are all idempotency moves. Read when RMT duplicates confuse.
- [indexer-deployment-block-truncates-history](indexer-deployment-block-truncates-history.md) — a deployment_block later than the real deployment makes the census skip every earlier
  day with no error; verify the eth_getCode boundary, compare per address not per symbol.
- [microbatch-append-window-must-be-strategy-aware](microbatch-append-window-must-be-strategy-aware.md)
  `remediated` — a hand-rolled whole-month window on a strategy-expression model re-appends
  the month on every runner slice; call apply_monthly_incremental_filter, check
  count() - uniqExact(grain) per month before pinning.
- [census-scalars-cross-job-scope](census-scalars-cross-job-scope.md) `remediated` — census
  scalars read across jobs admit tokens with no holder census (14 wrapper tokens); pin
  job_name to the job whose token set you serve.
- [zero-address-sign-flip-across-derivations](zero-address-sign-flip-across-derivations.md)
  `remediated` — transfer-derived balances hold MINUS minted supply at 0x0, the census holds
  the burned balance; consumers' `balance > 0` excluded it silently. Dropped at the source.
- [migrated-token-contract-alias-not-end-date](migrated-token-contract-alias-not-end-date.md)
  `remediated` — a retired contract fronting the live ledger (EURe/GBPe v1) must carry
  universe_aliases, never a date_end; compare coverage per address.
