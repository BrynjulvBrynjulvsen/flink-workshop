# Guided exercises

Work in pairs. Before every action, predict the result, then run it, observe the
output, inspect the SQL, and change one thing. Keep the Flink dashboard open.
Use a fresh workshop and send `initial` **once** in exercise 1. Later queries replay
that same Kafka input. Do not resend it for each query.

## 0. Find the execution boundary · 15 minutes

Run `./scripts/status.sh`. Find the JobManager and TaskManager in the dashboard.
Open `sql/00-tables.sql`: locate the remote execution target, Kafka address, source
startup mode, watermark and checkpoint interval.

**Success:** one TaskManager, four slots, no jobs yet. Explain which process plans
SQL and which process executes operators. If this is not true, use SETUP.md before
continuing. Seeing a SQL prompt alone is not proof of cluster execution.

## 1. Filter and publish paid orders · 25 minutes

**Predict:** `data/initial.jsonl` has five events. How many should reach `paid-orders`?

1. Edit `sql/exercises/01-filter.sql`. Insert `order_id`, `region`, `amount` into
   `paid_orders`, keeping only `status = 'PAID'`.
2. Submit `./scripts/sql.sh sql/exercises/01-filter.sql`.
3. Find the returned Job ID and RUNNING tasks on the dashboard.
4. Run `./scripts/read.sh paid-orders` in a second terminal.
5. Run `./scripts/send.sh initial` once.

**Observe:** four output records: o-1/120, o-2/80, o-3/50 and o-4/30. o-5 is cancelled.
Each output row is evidence that Flink processed that input and Kafka exposed its
output. A producer command finishing alone does not establish that.

**Inspect:** compare the source table's JSON schema with the SELECT output columns.
`CREATE TABLE` describes a connector; `INSERT INTO ... SELECT` launches a continuous job.

**Change one thing:** cancel the Job ID, add `AND amount >= 100`, then resubmit.
The new job replays the source and adds one output row, o-1/120. Old sink rows remain.
Ctrl+C stops only the terminal observer. Cancel your replacement job before exercise 2.

<details><summary>Hint and solution</summary>
Use `WHERE status = 'PAID'`. See `sql/solutions/01-filter.sql`. Do not submit both
versions concurrently. The SQL Client can report SQL errors while exiting normally,
so always check the JobManager's actual job status.
</details>

## 2. Revenue by event-time window · 30 minutes

**Predict:** all four paid orders belong to [12:00:00, 12:00:10), even though o-4
arrived after o-3. What are the total and count for each region?

1. Edit `sql/exercises/02-windows.sql` to use a ten-second `TUMBLE` over `event_time`.
2. Keep PAID orders and group by `window_start`, `window_end`, `region`.
3. Select the window bounds, region, `COUNT(*)`, and `CAST(SUM(amount) AS DECIMAL(10, 2))`.
4. Insert into `revenue_windows`, then submit the file.
5. Run `./scripts/read.sh revenue-windows` in another terminal.

**Observe before advancing:** no completed window yet. The latest event time is
12:00:08. The watermark is around 12:00:03, still before the window end. Waiting a
minute of wall time will not close it.

6. Run `./scripts/send.sh advance`. Wait a few seconds for the periodic watermark.

**Success:** two rows for [12:00:00, 12:00:10):

| Region | Count | Revenue |
| --- | ---: | ---: |
| Oslo | 3 | 200.00 |
| Bergen | 1 | 80.00 |

The MARKER at 12:00:20 advances source event time, but `WHERE status = 'PAID'` excludes
it from revenue. Its purpose is to make the finite example progress. Real streams
need their own arrival and idleness policy.

**Inspect:** `WATERMARK ... event_time - INTERVAL '5' SECOND` trades waiting time for
out-of-order tolerance. The window operator finalizes after the watermark passes its
end; a watermark is an assumption about progress, not proof that no older event exists.

**Change one thing:** on a fresh reset, use a 20-second window. Send `initial`, then
`advance`: the watermark is only 12:00:15, so there is no result yet. Send `recovery`
(event time 12:00:26) to advance it past 12:00:20. The first window still totals
Oslo 200 and Bergen 80. The 25-unit recovery event belongs to the next window.
This optional reset also erases previous topics; reestablish the baseline before continuing.

<details><summary>Hint and solution</summary>
`FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(event_time), INTERVAL '10' SECOND))`.
See `sql/solutions/02-windows.sql`.
</details>

## 2b. A late order · 25 minutes including discussion

Keep the baseline ten-second window job running with the initial window already
visible. If you ran the optional change, reset, submit the baseline solution, send
`initial` and then `advance`, and wait for its output.

**Predict:** what happens to an order at 12:00:03 that arrives now?

Run `./scripts/send.sh late`. It is a 999-unit Oslo order whose event time is behind
the watermark and whose window has finalized.

**Observe:** the finalized window still shows Oslo 200. The late order remains in
Kafka (`./scripts/read.sh orders`), but this SQL window aggregation does not revise
its already emitted result. Do not confuse “in Kafka” with “included in this window”.

**Inspect:** this query has no correction stream or explicit late-event output.

**Change one thing:** discuss a 30-second watermark delay. It waits longer and accepts
more delayed arrivals before closing; it cannot accommodate arbitrarily late data.
A fresh run over all retained data can produce different results because processing
and watermark emission timing differ. Use a reset and staged sends for a controlled
comparison, never claim replay recreates arrival timing.

**Success:** explain event time versus arrival time, why the marker matters, and why
more waiting changes both latency and completeness. Cancel the window job.

## 3. A continuously updating table · 25 minutes

**Predict:** what does a plain `GROUP BY region` output when another order arrives?

1. Edit `sql/exercises/03-totals.sql` to insert paid-order counts and revenue into
   `region_totals`, grouping by `region` with no time window.
2. Submit it and observe `./scripts/read.sh region-totals`.
3. Read each Kafka key and its newest value. Intermediate updates may be combined;
   do not expect a fixed number of physical records.

**Success with initial + advance + late input:** Oslo count 4 / revenue 1199,
Bergen count 1 / revenue 80. A non-windowed total includes the late paid order.
Without exercise 2b, Oslo is count 3 / revenue 200.

**Inspect:** `PRIMARY KEY (region) NOT ENFORCED` and `upsert-kafka` describe how a
new value replaces the current row for that region. Flink trusts the declared key;
it is not a database constraint checker. The Kafka log can contain several values
for a key. A materializing consumer keeps the latest, rather than summing updates.

**Change one thing:** explain what must change if the grouping becomes `(region, status)`:
SELECT, sink columns and primary key must all agree. An ordinary append-only Kafka
sink cannot represent arbitrary updates from this aggregation.

<details><summary>Solution</summary>
See `sql/solutions/03-totals.sql`. Leave this job running for recovery.
</details>

## 4. TaskManager recovery · 20 minutes

**Predict:** does restarting the worker erase the running total?

1. Open the totals job's **Checkpoints** tab. Wait for a COMPLETED checkpoint and
   note its ID. Record the current totals and Job ID.
2. Run `docker compose restart taskmanager`. Keep the JobManager and Kafka running.
3. Watch the same job recover and return to RUNNING. Its checkpoint page must show
   a restored checkpoint. A new Job ID or simply rerunning INSERT is not this exercise.
4. Run `./scripts/send.sh recovery` once.
5. Observe the latest Oslo upsert: count 5 / revenue 1224 with the late order, or
   count 4 / revenue 225 without it. Bergen remains count 1 / revenue 80.

**Inspect:** checkpoints coordinate operator state and source progress. Recovery can
replay records after the checkpoint. Append sinks in this workshop use at-least-once
output, so duplicate Kafka records are possible. Correct restored state does not
establish exactly-once external side effects. Upsert consumers replace a row by key.

**Change one thing:** discuss failure of the JobManager or Docker VM. This local
session cluster has no HA metadata store. A shared local volume supports this worker
restart demo, not durable production recovery from machine loss.

**Success:** the same job restores a completed checkpoint and continues its previous
state. Cancel it when finished. `docker compose down` stops the workshop.

## Debrief

Choose a real problem in your practice group. What is the event key? How long must
state live? Which timestamp defines correctness? How late can data arrive? Does the
sink need append records, updates, or transactional effects? Would a simple consumer,
Kafka Streams or a scheduled SQL query be easier to operate?

## 5. AI stretch · optional 30–40 minutes

Use [the AI stretch setup and runbook](AI-STRETCH.md) and `#/ai-demo` in the deck.
The supplied SQL pipeline uses CREATE MODEL and ML_PREDICT on the TaskManager.
Inspect those statements, run inference, and start a 12-comment shuffled pass.
Your routing exercise consumes validated outcomes; Java async remains an optional comparison.

**Predict:** can a comment be both inappropriate and useful? What should happen
when a pure insult contains no concrete complaint? Which flags refer to the original?

**Run:** complete `sql/exercises/04-feedback.sql`, using the column order in
`sql/04-feedback-tables.sql`. Keep all outcomes inspectable. Route model
validation errors to `error`, useful successful results to `feedback`, and others to `irrelevant`.
Choose null text for errors/irrelevant results, the sanitized text for inappropriate
useful feedback, and the exact original for appropriate useful feedback.

Submit `./scripts/sql.sh sql/exercises/04-feedback.sql` (stop the deck SQL job first).
The solution is `sql/solutions/04-feedback.sql`, also runnable from the deck.
End the INSERT with `ON CONFLICT DO DEDUPLICATE`: a repeated event/prompt/model key
uses its latest attempt. HTTP failures in SQL inference leave a FAILED job; inspect
its exceptions instead of expecting a per-comment error row.

**Observe:** compare actual model flags with expected labels in the inspector. A
structurally valid but wrong model result is still visible. SQL preserves appropriate
original text but cannot recover a complaint the model wrongly calls irrelevant.
A disagreement does not mean Flink failed to execute your query.

**Change one thing:** increase the source rate, or pause and stop inference and routing, change
one rule in the Modelfile, recreate the model, then replay. Compare prompt hashes,
attempts and decisions rather than assuming deterministic answers. Finally pause the
comment source and stop inference and routing. None of this requires resetting the order exercises.
