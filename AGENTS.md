# Working on Flink workshop

Read README.md, INTENT.md and CONTEXT.md. Keep the workshop standalone. Do not connect
to sibling Kafka runtimes. Exercises and demos must submit to the actual Docker
JobManager and run in TaskManagers, with no embedded execution fallback.

Preserve predict, run, observe, inspect SQL, change one thing. Keep solutions, fixtures,
expected results and presenter commands consistent. Use real cluster tests for execution
claims and label browser fixtures separately. Do not imply exactly-once external effects
from checkpoints or job status. Navigation must never submit jobs or produce data.

Shared Reveal assets are vendored with provenance in docs/FRAMEWORK.md; one-off styles
and logic belong outside slides/kafka-demo. Runtime requires no sibling checkout.
Run Compose validation, the real smoke test on a fresh dedicated stack, and proportional
browser checks. Never reset another project's data. Update CONTEXT.md with actual results.
