# Slide framework and provenance

This deck adapts the presentation framework from
[kafka-demo](https://github.com/BrynjulvBrynjulvsen/kafka-demo) and the teaching
structure from [kafka-lessons](https://github.com/BrynjulvBrynjulvsen/kafka-lessons).

`slides/kafka-demo/` is a verbatim snapshot of
`presentation/src/main/resources/META-INF/resources/kafka-demo/` at core commit
`937b37a6f73d21690628341d6760c8f02b4025af`. The source asset directory was clean when
copied. It includes the theme, `initializeDeck` / concept dispatch helpers, the Kafka
browser adapters, Reveal.js 5.2.1 and its MIT license. The workshop uses the theme
and deck initialization; the unused Kafka transport adapters remain with the snapshot.
No shared backend has been copied or started. A `SHA256SUMS` manifest records the
exact files, excluding the manifest itself.

The snapshot intentionally avoids a sibling checkout requirement. To update it,
inspect the core authoring contract, copy a reviewed asset revision as a unit,
regenerate checksums, update this revision and rerun the browser suite. Local
workshop styles and logic stay outside the vendored directory. Do not edit vendor
files to fix a one-off slide.

The original Kafka workshop supplied the order-processing teaching direction and
standalone-cluster context. This project owns its Docker network, Kafka topics,
checkpoint volume, connector image, SQL files and run scripts. No topic or service
from that older runtime is assumed.

The cluster snapshot slide explicitly reads JobManager state. Runnable checkpoint
slides add solution submission, fixture production and Kafka observation through this
workshop's own API. Job status, produced input and observed output remain separate
evidence. Navigation starts no job or producer. A separate read-only source-status poll keeps
the global stream indicator current. A failed refresh
visibly marks the last successful snapshot stale.

## Runnable checkpoint extension

The on-slide input / processing / output layout and explicit evidence labels follow
[kafka-migration-demo](https://github.com/BrynjulvBrynjulvsen/kafka-migration-demo),
especially its migration-flow view. The Flink view is implemented locally in
`slides/js/demos.js` and `slides/css/workshop.css`; no migration runtime or assets are
required. Live observation uses explicit opt-in polling instead of its WebSocket
stream. The SQL inspector and action controls call this workshop's own demo API.
The vendored Kafka framework remains unchanged.
