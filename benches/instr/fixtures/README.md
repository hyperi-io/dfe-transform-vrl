# benches/instr fixtures

The events the `instr` bench feeds the pipeline, and the fields each must come out with.

| File | What it holds |
|---|---|
| `w1/events.ndjson` | The 36 cases of `tests/fixtures/filebeat/cases.yaml` as the JSON event the pipeline reads: `message`, an empty `tags`, `timestamp` and the case's `_conf` where it has one. The lines are synthetic, with addresses from the documentation ranges. |
| `w1/expect.ndjson` | Each case's `expect` as one JSON object a line, the fields the output must carry. |

Setup checks every case's output against its expected fields, the way `tests/integration/filebeat_pipeline.rs` does: each leaf named must be present and equal, and the root `tags` array compares as a set.

The copy, deserialise and run arms commit the bytes of the input and the programs that ran, which follow from the fixture alone. The serialise arm commits the length of the written payloads, which the expected fields don't fix byte for byte. A year-less IOS timestamp takes the current year from the parser, so its length doesn't move with the date.
