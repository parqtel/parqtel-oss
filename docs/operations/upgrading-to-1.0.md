# Upgrading from 0.6.3

Each change is listed in the upgrade notes of the
[changelog](../../CHANGELOG.md). This page covers the order of work and the way
back.

## Before upgrading

- Copy the data directory or bucket prefix.
- **0.6.3 with a relative `data_dir`** (the default, and the container image):
  queries lose flushed data after a restart. The files are still on disk and
  this version reads them again.
- **Severity comparisons**: `<`, `<=` and `>` in log search now mean what they
  say (`<` and `<=` behaved as `>=`), and comparisons with `FATAL` mean 21 and
  above. Check saved queries and alerts that use them.
- **Delta temporality**: sums and histograms sent as deltas are
  now added up. Points already stored stay as they were, so `rate()` across the
  upgrade is wrong for those series.
- **Summaries**: update rules and dashboards that read a summary by its bare
  name. That name now returns quantiles; use `_sum` and `_count`.
- **OTLP senders**: server-side failures are now retryable.
- **Metrics**: `parqtel_alert_eval_skipped_total` is gone. Alerts wait for their
  own scan slot and are no longer skipped.
- **Aggregations over more than 1,000 series**: 0.6.3 summed only 1,000 of
  them. Values change to the true ones, so check alert thresholds tuned on the
  old numbers. A query that reads more than `query.max_raw_samples` samples now
  fails with HTTP 400.
- **Correlation**: `/v1/correlate` returns at most 10,000 events; a larger
  `limit` is lowered to that.
- **Object store prefixes.** A prefix now serves one dataset. If nodes with
  different `server.dataset` values share a prefix, they could read each other's
  blocks; all but the first to start now refuse to run. Give each its own prefix.
  Upgrade the compactor or a writer before the readers: until one of them has
  claimed the prefix, an upgraded reader sees only unflushed rows.
  A prefix that two datasets already shared holds both datasets' blocks, and the
  one that claims it sees them all: move to new prefixes if that matters.

## Single node

Stop 0.6.3, start the new version on the same data directory. No block is
rewritten and there is no migration step. In the background the node writes a
filter file for each older log and metric block, and an attribute list file
(`.parquet.attrs`) for each older log block; queries work meanwhile.

## Sharded, with object storage

1. Give every writer a stable, unique `server.node_id` and run one compactor. A
   duplicate now refuses to start.
2. Upgrade the compactor, then the readers, then the writers. Do not start with
   the readers: in a test with flushed blocks, a reader upgraded first returned
   6,000 of 30,000 records. In the order above the upgraded reader returned every
   record at each step. 0.6.3 readers missed some rows even before the upgrade.
   Keep the mixed period short: a 0.6.3 node does not know the lease, and may
   briefly see a catalog change that was never committed.

## Alert rules on counters

0.6.3 did not compute a lone `rate`, `increase`, `delta` or `irate` in an alert
rule: it compared the raw counter value. Such rules now compare the function's
result over their own range, so re-check their thresholds. An alert already open
from such a rule may carry different labels; resolve it once by hand.

The shipped `service-red` rules changed to `sum_over_time`, because span metrics
are one point per span. Change your own `rate` or `increase` rules over
`traces_service_*` the same way. `service-traffic-drop` now counts per service
and cannot see a service that stops completely. `coredns-traffic-drop` now sums
all series, and `external-secret-never-synced` sums across `status`.

## Alert rules that aggregate

0.6.3 added the series of each group together for `max by (...)` or
`avg by (...)`, and raised one alert per series for `avg(x)` without `by`. Both
now return what `/api/v1/query` returns, so re-check the thresholds of rules that
aggregate.

Their alerts also carry new labels. An alert already open under the old labels is
not evaluated again and stays open: resolve it once by hand in the console or
with `POST /api/v1/alerts/:id/resolve`.

## Rolling back

Stop the new version and start 0.6.3 on the same data.

- Set `PARQTEL_DATA_DIR` to an **absolute** path first, or 0.6.3 will not find
  the blocks after its restart. This was checked: with a relative directory it
  returns nothing, with an absolute one all rows, and upgrading again returns
  all rows.
- 0.6.3 cannot find non-ASCII terms written in a different case; the records
  are intact.
- Summary series stored by the new version keep their `_sum` and `_count`
  names.
- With object storage, stop every new node before starting 0.6.3 nodes.
  Objects under `_catalog/leases/` are ignored by 0.6.3 and can be removed.
  A sharded rollback in this order was tested on MinIO with log records
  (`scripts/checks/sharded_rollback.py`): every record written before and after
  it was returned once.
