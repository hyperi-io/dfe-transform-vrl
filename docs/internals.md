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
| Config sections | `transforms`, `enrichment_tables`, `batch_processing` |
| Endpoints | Push on 6000 (`direct`). Health and metrics on 9090 |
| Metrics | [Key metrics](#key-metrics), on `:9090/metrics` |

[repo]: https://github.com/hyperi-io/dfe-transform-vrl

It runs on the worker pool's threads, so a block's records run in parallel. Each thread takes one record at a time and keeps only its output bytes, and a record of 64 KiB or more runs by itself once the short ones are done. The batch engine around it decides when a block arrives and when it is released.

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
    accDescr: The batch engine hands a block of records to the process closure, the VRL compiler gives it the compiled program and the worker pool gives it threads. Inside, each record is parsed from JSON, run through the VRL program and serialised back to JSON. The out-batch goes to the produce sink. The closure names its failed records and the engine writes them to the dead-letter queue. Records the sink rejects go there too.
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
    dlq("<b>Dead-letter queue</b><br/><span>the engine writes it</span>")
    PC -->|out-batch| produce
    PC -->|failed records| dlq
  class engine,compiler,pool,parse,run,serialise,produce,dlq part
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

*Figure 1. L4 Detail -- Process closure. The arrows from VRL compiler and Worker pool bring what the closure runs with, not records. A record the produce sink rejects goes to the dead-letter queue too.* Up: [L3 Components -- dfe-transform-vrl](architecture.md).

## How it works

1. `sonic_rs::from_slice` parses each payload straight into a VRL `Value`. A record that isn't JSON, or nests deeper than sonic-rs accepts, is a [dead letter](#dead-letters).
2. The compiled program runs on the value in place.
3. `sonic_rs::to_vec` serialises each survivor, keyed by the sink topic where `sink.topic` is set.
4. The batch engine writes the block's dead letters and sends the out-batch with `TransportSender::send_batch`. It releases the block once the sink has the rest and the DLQ has every failed record.

A record that doesn't parse is counted in `records_error_total{stage="deserialise"}`, logged at debug (sampled) and reported to the security log by reason, with nothing from the record.

The compiler runs once at startup, against VRL's stdlib less the functions [Interfaces](#interfaces) lists, plus the two enrichment functions. The `.vrl` files in `transforms.dir` load in filename order, then `transforms.files` in the order given, and concatenate into one program, as Vector's `remap` does. A compile error quotes the failing line and stops startup.

`abort` drops a record and counts it in `abort_total`. Any other runtime error fails the record, counted in `records_error_total{stage="transform"}`. A result that can't be written as JSON is counted under `{stage="serialise"}`. A panic inside VRL, which grok and arithmetic functions can raise on record data, fails only that record because the release profile unwinds. A zone-less `parse_timestamp` reads UTC on every node.

## Dead letters

A record that isn't JSON, that the program fails on or whose result can't be serialised goes to the DLQ as it arrived, with its reason (and its source topic on `bus`). A record the sink would reject for good, such as one over its size limit, goes there as transformed, with the sink topic where one is set. All of these are written before the block is sent. A record the sink rejects during the send is written after it. The sink's answer doesn't name that record, so the block is sent again in halves until the record is refused by itself, and the others can arrive twice. The block is released only once the DLQ holds them all. A payload over `dlq.max_payload_bytes` (512 KiB by default) is cut and marked `truncated`. Set `null` to keep it whole.

A DLQ that rejects a write is retried with the block held. Blocks run one at a time so on `bus` the pipeline stops until the write lands. A `direct` source stops holding at its deadline and the sender retries. With `dlq.enabled: false` the record is dropped and counted in `pipeline_dead_letters_dropped_total` and the service warns once at start.

## DLQ destinations

With a transport on `bus`, a dead letter goes to the `dfe_transform_dlq` topic on the sink's brokers (the source's where only the source is on the bus). The topic has to exist and the service needs write access to it. A DFE deployment [creates the topic and grants the access](https://github.com/hyperi-io/dfe-infra/blob/main/docs/deployment/kafka/dead-letter-topics.md). With both transports `direct` the files are the only place.

- `dlq.kafka.common_topic` names another topic.
- `dlq.kafka.routing: per_table` adds `dlq.kafka.topic_suffix` to the record's source topic, or to `sink.topic` for a record the sink rejected. A pushed record uses the key it came with. A record with none of these goes to the common topic. Create the per-table topics yourself. A `^` pattern in `source.topics` stops startup with this routing, because it can read the topics the routing makes.

### DLQ modes

`dlq.mode` picks the places:

- `cascade`, the default, writes the topic, then the files where the topic rejects the write or doesn't acknowledge it within `dlq.kafka.send_timeout_ms`.
- `fan_out` writes both.
- `file_only` writes the files.
- `kafka_only` writes the topic.

A write no backend takes holds the block in every mode.

No retry can place an entry over the producer's `message.max.bytes`. Where Kafka is the only backend running, it's dropped and counted. So is one the broker rejects for its size, where it's over `batch.size` too. A smaller one holds the block. Keep the topic's `max.message.bytes` above `batch.size`.

Startup stops on each of these:

- A mode with no backend it can use, such as `kafka_only` with both transports `direct`.
- A DLQ topic that `source.topics` also reads, by name or by a `^` pattern. A topic of the same name on another cluster counts too.
- A `dlq.file.path` the service can't write, where the files are the only place.

### The files

A dead letter in the files lives only under `dlq.file.path` and is lost with the pod unless that path is a persistent volume. The chart limits the pod's volume to 1 GiB. Past that Kubernetes evicts the pod and the files go with it, so set `dlq.file.max_bytes` and `dlq.file.max_files` to stay under it, or mount a persistent volume. Both are unset by default. The first rotates the file before a write that would cross it (one write larger than that still lands whole) and the second is how many rotated files stay.

By default the files rotate hourly and rotated files are deleted after 30 days. `numbered` naming has no age limit. With `dlq.file.durable: true` a dead letter confirmed by the files survives a power loss.

## Interfaces

Either transport can be the source or the sink.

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

`get_env_var`, `get_hostname`, `http_request`, `dns_lookup`, `reverse_dns`, `parse_proto`, `encode_proto`, `validate_json_schema`, `decode_gzip`, `decode_zlib`, `decode_zstd`, `decode_lz4` and `decode_snappy` fail to compile as undefined functions. They read the host or a file the program names, or decompress with no bound on the output. `parse_etld` keeps its built-in suffix list and `parse_groks` its inline aliases, and their file arguments, `psl` and `alias_sources`, fail to compile.

`parse_groks` runs on grippo's grok where it can. grippo matches in linear time and gives vrl's object and error text. vrl's own grok backtracks, so a crafted line can cost it far more time. A call takes grippo only when its patterns and aliases are constants that name your aliases or a library name in `TESTED_NAMES` ([grok.rs](../src/engine/grippo/grok.rs)). These run on vrl's grok too: a Datadog matcher or filter, `(?s)`, a `NUMBER` grippo can't show is atomic, two captures on one path, a line that isn't UTF-8 and a search past grippo's backtrack budget.

A compiled grok pattern may weigh up to 32 MiB and a program's patterns 128 MiB together, both estimates of the memory a search needs. A program past either fails to compile, and the error shows the call. Only the patterns grippo takes are weighed.

Enrichment tables are read with `get_enrichment_table_record` and `find_enrichment_table_records`, and [their keys](reference/configuration.md#keys-and-defaults) are in the configuration reference. File, STIX and SQLite tables load into a hash map on their key columns and swap atomically, so an equality lookup on the key reads one bucket and any other lookup scans the rows. A lookup that ignores case reads a second map of the keys folded to lower case, built when the program is compiled and again with each reload.

A STIX indicator in CIDR notation (`10.0.0.0/8`) is also found by an address inside it - a lookup that pins `indicator` to `10.1.2.3` returns that row beside any row for the address itself, and `get_enrichment_table_record` fails as ambiguous when both exist.

MMDB tables use their reader. A table with a `refresh` block reloads in the background, and a `refresh.interval_secs` under 60, or a `refresh` on an MMDB table, stops startup. A table can't appear after startup, because the program checks its lookups against the tables when it compiles.

`pipelines/filebeat/` is a legacy, opt-in bundle that keeps DFE 2.0 and 2.1 filebeat feeds (Cisco Meraki, IOS, Umbrella) working. The image doesn't ship it. Any other feed uses dfe-transform-elastic. The wiring is in [the bundle's README](../pipelines/filebeat/README.md).

## Limits on a record

`chunks`, `decode_mime_q`, `encode_key_value`, `encode_logfmt`, `flatten`, `format_number`, `join`, `parse_aws_cloudwatch_log_subscription_message`, `parse_cbor`, `parse_cef`, `parse_csv`, `parse_grok`, `parse_groks`, `parse_influxdb`, `parse_json`, `parse_key_value`, `parse_logfmt`, `parse_query_string`, `parse_regex_all`, `parse_ruby_hash`, `parse_syslog`, `parse_tokens`, `parse_url`, `parse_xml`, `parse_yaml`, `replace`, `set`, `sieve`, `split`, `split_path`, `tag_types_externally`, `to_entries`, `unflatten`, `unnest` and `zip` are bounded ([bounded.rs](../src/engine/bounded.rs)). A record past a bound fails, and goes to the DLQ.

A parser checks its input against these limits before it parses ([values.rs](../src/engine/bounded/values.rs)).

<details><summary>The limit on each call's input</summary>

| Input | Limit |
|---|---|
| A record, as it arrives | A JSON count of 750,000 |
| `parse_json` | A JSON count of 750,000, at any length |
| `chunks` | 1 MiB |
| `decode_mime_q` | 1 MiB |
| `parse_aws_cloudwatch_log_subscription_message` | 1 MiB. Split a larger batch first |
| `parse_cef` | 1 MiB |
| `parse_csv` | 1 MiB |
| `parse_groks` | 1 MiB |
| `parse_influxdb` | 1 MiB |
| `parse_query_string` | 1 MiB |
| `parse_syslog` | 1 MiB |
| `parse_tokens` | 1 MiB |
| `parse_url` | 1 MiB |
| `parse_xml` | 1 MiB |
| `split` | 1 MiB |
| `split_path` | 1 MiB |
| `parse_cbor` | 256 KiB |
| `parse_groks` with a `rubyhash` filter | 256 KiB |
| `parse_ruby_hash` | 256 KiB |
| `parse_yaml` | 256 KiB |
| `parse_groks` with a `keyvalue` filter | 128 KiB |
| `parse_key_value` | 128 KiB |
| `parse_logfmt` | 128 KiB |
| `parse_grok` | 64 KiB |
| `parse_regex_all` | 64 KiB |
| `to_entries` | 93,750 entries |
| `tag_types_externally` | 93,750 values |
| Objects `unflatten` makes from keys | 93,750 a call |
| Objects a `parse_groks` filter makes from keys | 93,750 a call |
| Memory one record near these limits can take | Over 400 MB |

</details>

The JSON count adds 8 for each object, 2 for each array and 1 for each `,` and `:` outside strings, and `parse_json` with `max_depth` counts its document twice. `encode_key_value`, `encode_logfmt`, `flatten`, `format_number`, `join`, `replace`, `sieve` and `unnest` check what they are about to build against 32 MiB, which is an estimate of the result's size. `parse_yaml` checks a document that holds an alias against it, and `parse_xml` and `parse_influxdb` the names they repeat. `zip` over no arrays gives an empty array.

`set`, `unflatten`, `parse_xml`, `parse_ruby_hash` and the grok filters nest at most 128 levels. `set` adds at most 100,000 elements ahead of the ones it sets, and so do the keys a grok filter reads as paths. A document declares at most 4,096 XML namespaces, and line protocol makes at most 100,000 field and tag pairs a call. The `json` filter also keeps to the JSON count, and inside `array` it counts the marks in strings too. A hash literal, read by `parse_ruby_hash` or grok's `rubyhash` filter, must be shorter the deeper it nests past 64 levels.

## Scaling and failure

The wrapper bounds the buffers it holds. A name in brackets is the librdkafka key it sets:

| Buffer | Setting |
|---|---|
| Consumer prefetch | `source.max_buffer_bytes` (`queued.max.messages.kbytes`) |
| Transform chunk | `batch_processing.max_chunk_size`, a scalo section |
| Producer queue | `sink.max_buffer_bytes` (`queue.buffering.max.kbytes`) |
| Pod memory | The container limit, 512 MiB in the chart |

The 512 MiB limit is sized for one worker thread, which the default 500m CPU gives. Allow about 170 MiB more for each extra core (large records that peaked near 250 MB on one thread reached 730 MB on four), and more again for a program whose output is much larger than its input.

Those buffers, the compiled program and the enrichment tables share the pod's limit. A full producer queue comes back as backpressure, and the loop retries that block before reading another. A single fetch can go past the prefetch threshold. Under memory pressure scalo's governor pauses the assigned partitions without leaving the consumer group, and on the direct transport the listener answers `UNAVAILABLE`.

Compilation is the one startup cost that scales with the data. `engine::budget` reads the container limit before compiling and stops a start below the floor, naming the program size, the limit and the floor. Without it the kernel kills the process mid-compile, an exit-137 loop with nothing in the log.

A Push is answered once its records are delivered. A recoverable send failure is retried for at most this stage's hold on scalo's hold ladder, then answered `UNAVAILABLE`. The next hop gets at most the ladder's next-hop deadline of that. `source.acknowledgements.enabled: false` answers at receipt, and a crash then loses what was answered.

`/scaling/pressure`, on 9090, depends on the source transport. On `bus` it weighs the assigned partitions' consumer lag (0.7, full at 100,000 records) and worker-pool saturation (0.3). On `direct` it is worker-pool saturation alone. Memory at `scaling.memory_gate_threshold` (0.8) of the limit serves 100.

## Key metrics

The `stage` label of `records_error_total` is `deserialise` for bad input, `transform` for a program error and `serialise` for a result that can't be written. Each of those is a dead letter. `produce` is a send the transport calls permanent. The process then exits with the block's offsets uncommitted, and the restarted one reads the block again.

| Metric | Healthy when |
|---|---|
| `records_received_total` and `records_delivered_total` | Delivered tracks received, less aborts and failures |
| `records_error_total{stage}` | Flat |
| `pipeline_retries_total{stage="dlq"}` | 0. A climb is a DLQ rejecting writes |
| `abort_total` | Matches what the program means to filter |
| `execute_duration_seconds` | Steady. It sums a batch's records, so on several threads it can pass the time the batch took. A climb is a heavier program or bigger records |
| `pipeline_idle` | 0 once a source binds the transform |

## Related

- [Configuration](reference/configuration.md), env overrides, Kafka TLS, what reloads and the chart
- [dfe-transform-vector](https://github.com/hyperi-io/dfe-transform-vector), for Vector's transforms beyond `remap`
- [tests/TESTING.md](../tests/TESTING.md), the test tiers
