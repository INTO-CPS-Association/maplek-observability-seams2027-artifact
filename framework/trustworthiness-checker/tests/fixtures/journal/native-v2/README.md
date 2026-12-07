# Native classic fixture lineage

These JSONL files are schema-2 inputs for `rpio_journal_decoding`,
`rpio_maplek_observe`, `screw_detection_roots` and `test_rpio_observation`.
`manifest.json` records immutable bytes, extent, the configured clock label,
producer/study revisions, and original artifact locations. Source positions
are physical file lines; Knowledge global write sequence is a separate identity.

`clean-local` and `clean-redis` are fresh actual 70-cycle callback captures at
RPIO `952c943` and ScrewDetection `71d0e42`. They preserve physical clock labels
`python:time.time_ns` and `redis.server.time` respectively. The producer source
hashes were frozen around capture.

`latency-nominal` and `latency-uncertainty` are the earlier frozen 65-cycle
three-way pilot fixtures. The latter contains the deliberate uncertainty fault.
Their `classic-journal` replay label and disabled live sampling belong to that
experiment; these inputs are not reruns of the historical performance report.

The manifest also anchors the small hand-written native files in
`fixtures/rpio`. Those are protocol examples, not actual producer captures.

Other files under `tests/fixtures/journal` are schema-4 journals. The same
decoder reads both schemas, upgrading these schema-2 records to schema 4.
