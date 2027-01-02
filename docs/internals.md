# Process closure

The process closure is the part of [dfe-transform-vrl](architecture.md) that turns each block of records into an out-batch: parse, run the VRL program, serialise.

| | |
|---|---|
| Repo | [hyperi-io/dfe-transform-vrl][repo] |
| Code | `src/pipeline.rs`, `src/engine/`, `src/enrichment/` |
| Image | `ghcr.io/hyperi-io/dfe-transform-vrl` |
| Chart | Thin, assembled at release from `src/deployment.rs` |
| Config reference | [reference/configuration.md](reference/configuration.md) |
| Example config | [config.example.yaml](../config.example.yaml) |
| Config sections | `transforms`, `vrl`, `enrichment_tables`, `dlq`, `batch_processing` |
| Endpoints | Push on 6000 (`direct`). Health and metrics on 9090 |
| Metrics | [Key metrics](#key-metrics), on `:9090/metrics` |

[repo]: https://github.com/hyperi-io/dfe-transform-vrl

It runs on the worker pool's threads and a block's records run in parallel. Each thread takes one record at a time and keeps its output bytes, or the record as it arrived and a reason where it failed. A record of 64 KiB or more runs by itself once the short ones are done. The batch engine around it decides when a block arrives and when it is released.

```mermaid
---
config:
  theme: base
  look: neo
  fontFamily: Inter, -apple-system, Segoe UI, Roboto, Helvetica, Arial, sans-serif
  flowchart:
    curve: linear
    nodeSpacing: 40
    rankSpacing: 64
    padding: 18
    wrappingWidth: 280
    htmlLabels: true
  elk:
    preset: modelOrder
    nodePlacementStrategy: BRANDES_KOEPF
    nodePlacementAlignment: BALANCED
  themeVariables:
    fontSize: 15px
    lineColor: "#64748B"
    primaryTextColor: "#0F172A"
    nodeBorder: "#334155"
    clusterBorder: "#0072B2"
    edgeLabelBackground: "#FFFFFF"
  themeCSS: >-
    p{margin:0}
    .node[data-look] rect,.node[data-look] path,.node[data-look] polygon,.node[data-look] .outer-path{filter:drop-shadow(0 1px 2px rgba(15,23,42,.10)) drop-shadow(0 6px 14px rgba(15,23,42,.10))}
    .node rect{rx:10px;ry:10px}
    .cluster rect{rx:16px;ry:16px}
    .node .label div{min-width:150px}
    .node.decision .label div{min-width:0}
    .cluster[data-look] rect{filter:none}
    .nodeLabel{line-height:1.35}
    .nodeLabel b{font-weight:600;font-size:15px;letter-spacing:-0.01em}
    .nodeLabel span{font-size:12.5px;font-weight:400;color:#334155}
    .cluster-label span.nodeLabel{display:inline-block;background:#FFFFFF;color:#0B2A3F;border:1.5px solid #0072B2;border-radius:999px;padding:2px 12px;font-size:11.5px;font-weight:700;letter-spacing:.09em;text-transform:uppercase}
    .flowchart-link{stroke-width:1.75px}
    .labelBkg{background:transparent!important}
    span.edgeLabel{display:inline-block;background:#FFFFFF!important;color:#1E293B;border:1px solid #94A3B8;border-radius:999px;padding:2px 10px;font-size:12px;font-weight:500}
    span.edgeLabel p{background:transparent!important}
    span.edgeLabel:empty{display:none}
    .label-icon{width:20px;height:20px;vertical-align:-4px;margin-right:6px}
    .icon-shape path[stroke-width="0"][fill="none"]{fill:#FFFFFF;stroke:#FFFFFF;stroke-width:12px;stroke-linejoin:round}
    .icon-shape p{background:transparent!important;color:#0F172A}
    .ingest .label-icon{color:#0E8A7D}
    .xform .label-icon{color:#7B4FB0}
    .load .label-icon{color:#0072B2}
    .bus .label-icon{color:#A8517F}
    .store .label-icon{color:#00785A}
    .ui .label-icon{color:#D9480F}
    .ext .label-icon{color:#64748B}
---
flowchart TB
    accTitle: L4 Detail -- Process closure
    accDescr: The batch engine hands a block of records to the process closure, the VRL compiler gives it the compiled program and the worker pool gives it threads. Inside, each record is parsed from JSON, run through the VRL program and serialised back to JSON. The out-batch goes to the produce sink. The closure names its failed records and the engine writes them to the dead-letter queue.
    compiler("<b>VRL compiler</b><br/><span>the program</span>")
    engine("<b>Batch engine</b><br/><span>a block of records</span>")
    pool("<b>Worker pool</b><br/><span>threads</span>")
    subgraph PC["Process closure"]
        direction LR
        parse("<b>Parse JSON</b><br/><span>sonic-rs</span>")
        run("<b>Run VRL program</b><br/><span>per record</span>")
        serialise("<b>Serialise JSON</b><br/><span>survivors only</span>")
        parse --> run --> serialise
    end
    produce("<b>Produce sink</b><br/><span>the out-batch</span>")
    compiler -.->|program| PC
    engine -->|block| PC
    pool -.->|threads| PC
    dlq("<b>Dead letters</b><br/><span>Kafka topic or files</span>")
    PC -->|out-batch| produce
    PC -.->|failed records| dlq
  class engine,compiler,pool,parse,run,serialise,produce part
  class dlq error
    %% merrow:begin
    classDef ingest fill:#FFFFFF,stroke:#0E8A7D,stroke-width:3px,color:#0F172A
    classDef xform fill:#FFFFFF,stroke:#7B4FB0,stroke-width:3px,color:#0F172A
    classDef load fill:#FFFFFF,stroke:#0072B2,stroke-width:3px,color:#0F172A
    classDef bus fill:#FFFFFF,stroke:#A8517F,stroke-width:3px,color:#0F172A
    classDef store fill:#FFFFFF,stroke:#00785A,stroke-width:3px,color:#0F172A
    classDef ui fill:#FFFFFF,stroke:#D9480F,stroke-width:3px,color:#0F172A
    classDef ext fill:#F4F6F8,stroke:#94A3B8,stroke-width:1.5px,stroke-dasharray:5 4,color:#0F172A
    classDef decision fill:#FFFFFF,stroke:#9A6700,stroke-width:3px,color:#0F172A
    classDef error fill:#FFFFFF,stroke:#C2410C,stroke-width:3px,color:#0F172A
    classDef control fill:#FFFFFF,stroke:#334155,stroke-width:3px,color:#0F172A
    classDef part fill:#FFFFFF,stroke:#94A3B8,stroke-width:1.5px,color:#0F172A
    style PC fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    %% merrow:end
```

*Figure 1. L4 Detail -- Process closure. The arrows from VRL compiler and Worker pool bring what the closure runs with, not records.* Up: [L3 Components -- dfe-transform-vrl](architecture.md).

## How it works

1. `sonic_rs::from_slice` parses each payload straight into a VRL `Value`. A record that isn't JSON, or nests deeper than sonic-rs accepts, is a [dead letter](#dead-letters).
2. The compiled program runs on the value in place.
3. `sonic_rs::to_vec` serialises each survivor, keyed by the sink topic where `sink.topic` is set.
4. The batch engine writes the block's dead letters and sends the out-batch with `TransportSender::send_batch`. It releases the block once the sink has the rest and every failed record is [dead-lettered or dropped](#dead-letters).

A record that doesn't parse is counted in `records_error_total{stage="deserialise"}` and logged at debug (sampled). The security log reports it as `payload_not_json`, with nothing from the record. A payload over the [value limit](reference/limits.md) isn't parsed. It is counted under `{stage="value_limit"}` and reported as `payload_over_value_limit`.

The security log takes at most one line for each reason every 10 s. `records_error_total` counts every record.

The compiler runs once at startup, against VRL's stdlib less the functions [Interfaces](#interfaces) lists, plus the two enrichment functions. The `.vrl` files in `transforms.dir` load in filename order, then `transforms.files` in the order given. They concatenate into one program, as Vector's `remap` does. A compile error quotes the failing line and stops startup.

`abort` drops a record and counts it in `abort_total`. Any other runtime error fails the record, counted in `records_error_total{stage="transform"}`. A result that can't be written as JSON is counted under `{stage="serialise"}`. A panic inside VRL, which grok and arithmetic functions can raise on record data, fails only that record because the release profile unwinds. A zone-less `parse_timestamp` reads UTC on every node.

## Dead letters

A record that isn't JSON, that holds too many values, that the program fails on or whose result can't be serialised goes to the DLQ as it arrived. It carries its reason (and its source topic on `bus`). A record the sink would reject for good, such as one over its size limit, goes there as transformed, with the sink topic where one is set. All of these are written before the block is sent.

A record the sink rejects during the send is written after it. Because the sink's answer doesn't name that record, the block is sent again in halves until the record is rejected by itself. The others can arrive twice. The block is released once each failed or rejected record is dead-lettered or dropped.

A dead-letter file holds the whole payload unless `dlq.max_payload_bytes` is a number. Unset, only the topic's copy is cut and marked `truncated`. The cut is to 512 KiB or less to fit a lower `message.max.bytes`.

In `cascade` and `fan_out` the files take the whole record beside that copy. Where the topic is the only backend (`kafka_only`, or the files didn't start or their write failed), only the cut copy is kept.

A number in `dlq.max_payload_bytes` cuts every copy to that size. `null` cuts nothing.

A DLQ that rejects a write is retried with the block held. Blocks run one at a time so on `bus` the pipeline stops until the write lands. A `direct` source stops holding at its deadline and the sender retries. With `dlq.enabled: false` the record is dropped and counted in `pipeline_dead_letters_dropped_total` and the service warns once at start.

## DLQ destinations

With a transport on `bus`, a dead letter goes to the `dfe_transform_dlq` topic on the sink's brokers (the source's where only the source is on the bus). The topic has to exist and the service needs write access to it. A DFE deployment [creates the topic and grants the access](https://github.com/hyperi-io/dfe-infra/blob/main/docs/deployment/kafka/dead-letter-topics.md). With both transports `direct` there is no Kafka client and the files are the only place.

- `dlq.kafka.common_topic` names another topic.
- `dlq.kafka.routing: per_table` adds `dlq.kafka.topic_suffix` to the record's source topic, or to `sink.topic` for a record the sink rejected. A pushed record uses the key it came with. A record with none of these goes to the common topic. On a `direct` source the pusher sets the key and so chooses which `<key>.dlq` topic the service writes to. Create the per-table topics yourself. A `^` pattern in `source.topics` stops startup with this routing, because it can read the topics the routing makes.

### DLQ modes

`dlq.mode` picks the places:

- `cascade`, the default, writes the topic, then the files where the topic rejects the write or doesn't acknowledge it within `dlq.kafka.send_timeout_ms`.
- `fan_out` writes both.
- `file_only` writes the files.
- `kafka_only` writes the topic.

A write no backend takes holds the block in every mode. The one exception is an entry the topic rejects for its size where the topic is the only backend running. It's dropped and counted in `pipeline_dead_letters_dropped_total{reason="too_large"}`. A resend that times out still holds the block.

Keep the topic's `max.message.bytes` at the broker's 1 MiB default or more. A payload travels as base64, which makes a copy cut at 512 KiB about 700 KiB.

Startup stops on each of these:

- A mode with no backend it can use, such as `kafka_only` with both transports `direct`.
- A DLQ topic that `source.topics` also reads, by name or by a `^` pattern. A topic of the same name on another cluster counts too.
- A `dlq.file.path` the service can't write, where the files are the only place.
- No backend of the mode starting, such as `kafka_only` with a librdkafka option its producer refuses. Where only the source is on `bus`, that producer takes `source.librdkafka_options`.

## Dead-letter files

A dead letter in the files lives only under `dlq.file.path` and is lost with the pod unless that path is a persistent volume. The chart limits the pod's volume to 2 GiB. By default the files take no more than 1 GiB between them, or twice `dlq.file.max_bytes` where that is more.

The live file rotates at 128 MiB. Each rotation deletes the oldest rotated files that don't fit under the total, except the newest one. Setting both `dlq.file.max_bytes` and `dlq.file.max_files` replaces that total. One write larger than `dlq.file.max_bytes` still lands whole.

Past the volume's limit Kubernetes evicts the pod and the files go with it. Keep `dlq.file.max_total_bytes` below the volume's limit or mount a persistent one.

By default the files rotate hourly and rotated files are deleted after 30 days. `numbered` naming has no age limit. With `dlq.file.durable: true` a dead letter confirmed by the files survives a power loss.

## Interfaces

The source and the sink are set separately so one can be `bus` and the other `direct`.

| Transport | As the source | As the sink |
|---|---|---|
| `bus` (or `kafka`) | A Kafka consumer | A Kafka producer |
| `direct` (or `grpc`) | A Push listener on 6000 | A gRPC client to the next stage's listener |

Transform files hold raw VRL, not Vector YAML:

```vrl
# transforms/01_parse.vrl
.parsed = parse_json!(.message)
del(.message)

# transforms/02_enrich.vrl
.environment = string(.labels.env) ?? "unknown"
.processed_at = now()
```

`get_env_var`, `get_hostname`, `http_request`, `dns_lookup`, `reverse_dns`, `parse_proto`, `encode_proto`, `validate_json_schema`, `decode_gzip`, `decode_zlib`, `decode_zstd`, `decode_lz4` and `decode_snappy` fail to compile as undefined functions. They read the host or a file the program names, or decompress with no bound on the output. `parse_etld` keeps its built-in suffix list and `parse_groks` its inline aliases. Their file arguments, `psl` and `alias_sources`, fail to compile.

`parse_groks` runs on grippo's grok where it can. grippo matches in linear time and gives vrl's object and error text. A call runs on vrl's grok instead where it has any of these:

- a pattern or alias that isn't a constant
- a name that is neither one of your aliases nor in `TESTED_NAMES` ([grok.rs](../src/engine/grippo/grok.rs))
- an empty pattern, `(?s)` or `(?-s`
- a Datadog matcher or filter
- a field path that isn't letters, digits and `_` joined by dots
- a `NUMBER` grippo can't show is atomic, or two captures on one path
- a pattern grippo can't build

A line that isn't UTF-8 and a search past grippo's backtrack budget run on vrl's grok too. The patterns grippo takes have [weight limits](reference/limits.md#grok-pattern-weights).

Enrichment tables are read with `get_enrichment_table_record` and `find_enrichment_table_records`. [Their keys](reference/configuration.md#keys-and-defaults) are in the configuration reference. File, STIX and SQLite tables load into a hash map on their key columns and swap atomically. An equality lookup on the key reads one bucket and any other lookup scans the rows. A lookup that ignores case reads a second map of the keys folded to lower case, built when the program is compiled and again with each reload.

A STIX indicator in CIDR notation (`10.0.0.0/8`) is also found by an address inside it - a lookup that pins `indicator` to `10.1.2.3` returns that row beside any row for the address itself. `get_enrichment_table_record` fails as ambiguous when both exist.

MMDB tables use their reader. A table with a `refresh` block reloads in the background. A `refresh.interval_secs` under 60, or a `refresh` on an MMDB table, stops startup. A table can't appear after startup, because the program checks its lookups against the tables when it compiles.

`pipelines/filebeat/` is a legacy, opt-in bundle that keeps DFE 2.0 and 2.1 filebeat feeds (Cisco Meraki, IOS, Umbrella) working. It is one VRL file and `timezones.csv`. The engine has no code for it and the image doesn't ship it. Any other feed uses dfe-transform-elastic. The wiring is in [the bundle's README](../pipelines/filebeat/README.md).

## Scaling and failure

The wrapper bounds the buffers it holds. A name in brackets is the librdkafka key it sets:

| Buffer | Setting |
|---|---|
| Consumer prefetch | `source.max_buffer_bytes` (`queued.max.messages.kbytes`) |
| Transform chunk | `batch_processing.max_chunk_size`, a scalo section |
| Producer queue | `sink.max_buffer_bytes` (`queue.buffering.max.kbytes`) |
| Pod memory | The container limit, 512 MiB in the chart |

The 512 MiB limit is sized for one worker thread, which the default 500m CPU gives. Records under 64 KiB run in parallel. Measure your program's peak before you add cores. A program whose output is much larger than its input needs more again.

Those buffers, the compiled program and the enrichment tables share the pod's limit. A full producer queue comes back as backpressure and the loop retries that block before reading another. The consumer fetches from Kafka in small blocks, and a key in `source.librdkafka_options` replaces any of those settings bar `message.max.bytes`. The consumer's always equals its `fetch.max.bytes`, and yours reaches only a dead-letter producer built from the source's settings. A single fetch can go past the prefetch threshold. Under memory pressure scalo's governor pauses the assigned partitions without leaving the consumer group. On the direct transport the listener answers `UNAVAILABLE`.

Before the program compiles, `engine::budget` reads the container limit. It stops a start below the floor for the program's size, naming that size, the limit and the floor. Without it the kernel kills the process mid-compile, an exit-137 loop with nothing in the log. Enrichment tables load at startup too and this check doesn't count them.

A Push is answered once its records are delivered. A recoverable send failure is retried for at most this stage's hold on scalo's hold ladder, then answered `UNAVAILABLE`. The next hop gets at most the ladder's next-hop deadline of that. `source.acknowledgements.enabled: false` answers at receipt. A crash then loses what was answered.

`/scaling/pressure`, on 9090, depends on the source transport. On `bus` it weighs the assigned partitions' consumer lag (0.7, full at 100,000 records) and worker-pool saturation (0.3). On `direct` it is worker-pool saturation alone. Memory at `scaling.memory_gate_threshold` (0.8) of the limit serves 100.

## Key metrics

The `stage` label of `records_error_total` is `deserialise` for bad input, `value_limit` for a payload that holds too many values, `transform` for a program error and `serialise` for a result that can't be written. Each of those is a dead letter. `produce` is a send the transport calls permanent.

After a `produce` failure the process exits with the block unreleased. On `bus` the restarted process reads it again. A `direct` sender is answered `UNAVAILABLE` and retries.

| Metric | Healthy when |
|---|---|
| `records_received_total` and `records_delivered_total` | Delivered tracks received, less aborts and failures |
| `records_error_total{stage}` | Flat |
| `pipeline_retries_total{stage="dlq"}` | 0. A climb is a DLQ rejecting writes |
| `abort_total` | Matches what the program means to filter |
| `execute_duration_seconds` | Steady. A climb is a heavier program or bigger records |
| `pipeline_idle` | 0 once a source binds the transform |

`execute_duration_seconds` sums a batch's records. On several threads it can pass the time the batch took.

## Related

- [Configuration](reference/configuration.md), env overrides, Kafka TLS, what reloads and the chart
- [Limits on a record](reference/limits.md), what each VRL call takes and what happens past it
- [dfe-transform-vector](https://github.com/hyperi-io/dfe-transform-vector), for Vector's transforms beyond `remap`
- [tests/TESTING.md](../tests/TESTING.md), the test tiers
