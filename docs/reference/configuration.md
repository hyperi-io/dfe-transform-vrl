# Configuration

How dfe-transform-vrl reads its config, what each setting needs to change, and the chart a release ships. Every key is in [config-schema.yaml](../config-schema.yaml).

## Operating notes

The transform's sections are `pipeline`, `source`, `sink`, `transforms`, `enrichment_tables` and `dlq`, and [config-schema.yaml](../config-schema.yaml) lists every key in them. `--config` or `DFE_TRANSFORM_VRL_CONFIG` names the file, and it is the only file read. It is watched for changes however it was named, see [Reload](#reload). With neither, the wrapper reads scalo's cascade: `./.env`, then `defaults`, `settings` and `settings.<env>` files (`.yaml` or `.yml`) from the working directory, `./config/`, `/config/` and `~/.config/<APP_NAME>/`. A `config.yaml` in any of them is not read.

The big dials have flat env var overrides for K8s. These are every flat name `apply_flat_env` in `src/config/loader.rs` reads:

<details>
<summary>Flat env var names</summary>

| Env Var | Config Field |
|---|---|
| `DFE_TRANSFORM_VRL_PIPELINE_NAME` | `pipeline.name` |
| `DFE_TRANSFORM_VRL_KAFKA_SASL_USERNAME` | `source.sasl.username` + `sink.sasl.username` |
| `DFE_TRANSFORM_VRL_KAFKA_SASL_PASSWORD` | `source.sasl.password` + `sink.sasl.password` |
| `DFE_TRANSFORM_VRL_KAFKA_SASL_MECHANISM` | `source.sasl.mechanism` + `sink.sasl.mechanism` |
| `DFE_TRANSFORM_VRL_KAFKA_SECURITY_PROTOCOL` | `source.tls.enabled` + `sink.tls.enabled` |
| `DFE_TRANSFORM_VRL_SOURCE_TRANSPORT` | `source.transport` (`bus`, `kafka`, `direct` or `grpc`) |
| `DFE_TRANSFORM_VRL_SOURCE_LISTEN` | `source.listen` |
| `DFE_TRANSFORM_VRL_SOURCE_BROKERS` | `source.brokers` |
| `DFE_TRANSFORM_VRL_SOURCE_TOPICS` | `source.topics` |
| `DFE_TRANSFORM_VRL_SOURCE_GROUP_ID` | `source.group_id` |
| `DFE_TRANSFORM_VRL_SOURCE_SASL_USERNAME` | `source.sasl.username` |
| `DFE_TRANSFORM_VRL_SOURCE_SASL_PASSWORD` | `source.sasl.password` |
| `DFE_TRANSFORM_VRL_SINK_TRANSPORT` | `sink.transport` (`bus`, `kafka`, `direct` or `grpc`) |
| `DFE_TRANSFORM_VRL_SINK_ENDPOINT` | `sink.endpoint` |
| `DFE_TRANSFORM_VRL_SINK_BROKERS` | `sink.brokers` |
| `DFE_TRANSFORM_VRL_SINK_TOPIC` | `sink.topic` |
| `DFE_TRANSFORM_VRL_SINK_KEY_FIELD` | `sink.key_field` |
| `DFE_TRANSFORM_VRL_SINK_COMPRESSION` | `sink.compression` |
| `DFE_TRANSFORM_VRL_SINK_SASL_USERNAME` | `sink.sasl.username` |
| `DFE_TRANSFORM_VRL_SINK_SASL_PASSWORD` | `sink.sasl.password` |
| `DFE_TRANSFORM_VRL_TRANSFORMS_DIR` | `transforms.dir` |
| `DFE_TRANSFORM_VRL_DLQ_ENABLED` | `dlq.enabled` |
| `DFE_TRANSFORM_VRL_DLQ_MODE` | `dlq.mode` |
| `DFE_TRANSFORM_VRL_DLQ_QUEUE_CAPACITY` | `dlq.queue_capacity` |
| `DFE_TRANSFORM_VRL_DLQ_BATCH_SIZE` | `dlq.batch_size` |
| `DFE_TRANSFORM_VRL_DLQ_FLUSH_INTERVAL_MS` | `dlq.flush_interval_ms` |
| `DFE_TRANSFORM_VRL_DLQ_MAX_PAYLOAD_BYTES` | `dlq.max_payload_bytes` |
| `DFE_TRANSFORM_VRL_DLQ_FILE_ENABLED` | `dlq.file.enabled` |
| `DFE_TRANSFORM_VRL_DLQ_FILE_PATH` | `dlq.file.path` |
| `DFE_TRANSFORM_VRL_DLQ_FILE_ROTATION` | `dlq.file.rotation` |
| `DFE_TRANSFORM_VRL_DLQ_FILE_MAX_AGE_DAYS` | `dlq.file.max_age_days` |
| `DFE_TRANSFORM_VRL_DLQ_FILE_MAX_BYTES` | `dlq.file.max_bytes` |
| `DFE_TRANSFORM_VRL_DLQ_FILE_MAX_FILES` | `dlq.file.max_files` |
| `DFE_TRANSFORM_VRL_DLQ_FILE_NAMING` | `dlq.file.naming` |
| `DFE_TRANSFORM_VRL_DLQ_FILE_DURABLE` | `dlq.file.durable` |
| `DFE_TRANSFORM_VRL_DLQ_KAFKA_ENABLED` | `dlq.kafka.enabled` |
| `DFE_TRANSFORM_VRL_DLQ_KAFKA_ROUTING` | `dlq.kafka.routing` |
| `DFE_TRANSFORM_VRL_DLQ_KAFKA_TOPIC_SUFFIX` | `dlq.kafka.topic_suffix` |
| `DFE_TRANSFORM_VRL_DLQ_KAFKA_COMMON_TOPIC` | `dlq.kafka.common_topic` |
| `DFE_TRANSFORM_VRL_DLQ_KAFKA_SEND_TIMEOUT_MS` | `dlq.kafka.send_timeout_ms` |
| `DFE_TRANSFORM_VRL_DLQ_TOPIC` | `dlq.kafka.common_topic` |

</details>

`KAFKA_SECURITY_PROTOCOL` turns TLS on when its value contains `SSL`, and no value turns it off. `DLQ_TOPIC` also sets `dlq.kafka.routing` to `common`, and outranks `_DLQ_KAFKA_COMMON_TOPIC`.

An empty value reads as unset. Every other key of the same sections takes the double-underscore form, `DFE_TRANSFORM_VRL_SINK__TOPIC` for `sink.topic`, and a flat name outranks it.

The chart mounts the Kafka Secret's `username` and `password` into both endpoint pairs, and its `sasl.mechanism` (`PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`) into `KAFKA_SASL_MECHANISM`. Outside the chart the shared `KAFKA_SASL_*` names reach both endpoints, and the per-endpoint names override them.

Either half turns SASL on, an enabled block still missing one once the env layer has run stops startup, and the password is redacted on every output path (`x-scalo-secret` + `writeOnly` in the emitted schema).

`librdkafka_options` is shown as plain text, so a key that names a password or a secret stops startup, as do `*key.pem` and `sasl.oauthbearer.config`.

For Kafka over TLS with a private CA: `tls.ca_paths` takes paths, and the chart mounts no certificate file. Put the CA's PEM text in the rendered config instead:

```yaml
config:
  source:
    tls:
      enabled: true
    librdkafka_options:
      ssl.ca.pem: |
        -----BEGIN CERTIFICATE-----
        ...
        -----END CERTIFICATE-----
```

The same two keys go under `sink`. A CA is public, so a ConfigMap can hold it. Mutual TLS is not supported through the chart, which mounts no client key. KEDA scales on CPU and opens no Kafka connection, so it needs no CA.

In production (`APP_ENV=production`) a Kafka `source` or `sink` without TLS stops startup unless that side's `allow_insecure_transport` is `true` (default `false`, env `DFE_TRANSFORM_VRL_SOURCE__ALLOW_INSECURE_TRANSPORT` or `DFE_TRANSFORM_VRL_SINK__ALLOW_INSECURE_TRANSPORT`), for in-cluster traffic a mesh already encrypts. SASL PLAIN needs TLS in every environment. Production also stops on `tls.skip_verify: true`, which `allow_insecure_transport` doesn't lift.

On the direct transport `source.tls` and `sink.tls` do nothing. `source.listen_tls` serves the Push listener over TLS and takes scalo's server `tls` section (`profile`, `cert_file`, `key_file`, `ca_files`, `client_auth`). `sink.endpoint_tls` is scalo's client `tls` section for an `https://` `sink.endpoint` (`profile`, `trust`, `ca_paths`, `server_name`). Both are in scalo-rs `docs/api/tls.md`. Unset, the listener serves plaintext and an `https://` endpoint takes scalo's client defaults:

```yaml
source:
  transport: direct
  listen_tls:
    profile: cnsa2
    cert_file: /etc/tls/tls.crt
    key_file: /etc/tls/tls.key
sink:
  transport: direct
  endpoint: https://dfe-loader:6000
  endpoint_tls:
    profile: cnsa2
    trust: bundle
    ca_paths: /etc/tls/ca.crt
```

In production (`APP_ENV=production`) a `source.listen` off loopback with no `source.listen_tls` stops startup unless `source.allow_insecure_transport` is `true` (default `false`, env `DFE_TRANSFORM_VRL_SOURCE__ALLOW_INSECURE_TRANSPORT`), for in-cluster traffic a mesh already encrypts.

scalo's settings share the config file. `metrics`, `logger`, `memory`, `scaling`, `worker_pool`, `batch_processing`, `self_regulation`, `version_check` and `otel_tracing` are resolved by scalo, not by the wrapper. scalo reads the file given with `--config` as its settings layer, once at startup, so those sections take effect from the mounted `config.yaml` beside the wrapper's:

```yaml
scaling:
  memory_gate_threshold: 0.8
batch_processing:
  max_chunk_size: 10000
```

A `config.yaml` in the working directory is not read, so a scalo section in it changes nothing. Pass the file with `--config`.

The env layer outranks the file, and there the section nests on a **double** underscore:

```bash
METRICS_ADDR=0.0.0.0:9090          # or DFE_TRANSFORM_VRL_METRICS__ADDRESS
LOG_LEVEL=debug                    # or DFE_TRANSFORM_VRL_LOGGER__LEVEL
LOG_FORMAT=json                    # or DFE_TRANSFORM_VRL_LOGGER__FORMAT
DFE_TRANSFORM_VRL_SCALING__MEMORY_GATE_THRESHOLD=0.8
DFE_TRANSFORM_VRL_BATCH_PROCESSING__MAX_CHUNK_SIZE=10000
DFE_TRANSFORM_VRL_OTEL_TRACING__ENABLED=false    # OTLP span export, on by default
DFE_TRANSFORM_VRL_METRICS__OTEL__ENABLED=false   # OTLP metric push, on by default
```

A single underscore (`DFE_TRANSFORM_VRL_METRICS_ADDRESS`) produces a flat key that matches no section and is ignored, and scalo warns for that spelling at startup. The memory guard is the exception: scalo reads `DFE_TRANSFORM_VRL_MEMORY_LIMIT_BYTES`, `DFE_TRANSFORM_VRL_MEMORY_PRESSURE_THRESHOLD` and `DFE_TRANSFORM_VRL_MEMORY_CGROUP_HEADROOM` on a single underscore.

## Keys and defaults

The keys of the transform's sections, with the value each has when unset. `-` means no value. [config-schema.yaml](../config-schema.yaml) has each type, and the keys inside `listen_tls` and `endpoint_tls`.

The pipeline identity and the VRL files:

| Key | Default |
|---|---|
| `pipeline.name` | `default` |
| `pipeline.batch_size` | `1000`, not applied |
| `pipeline.batch_timeout_ms` | `100`, not applied |
| `transforms.dir` | - |
| `transforms.files` | - |

The source, on either transport:

<details>
<summary>Source keys</summary>

| Key | Default |
|---|---|
| `source.transport` | `bus` |
| `source.listen` | `0.0.0.0:6000` |
| `source.listen_tls` | - |
| `source.allow_insecure_transport` | `false` |
| `source.brokers` | `localhost:9092` |
| `source.topics` | `events` |
| `source.group_id` | `dfe-transform-vrl` |
| `source.auto_offset_reset` | `latest` |
| `source.session_timeout_ms` | `30000` |
| `source.statistics_interval_ms` | `5000` |
| `source.commit_interval_ms` | `5000`, not applied |
| `source.max_buffer_bytes` | `67108864` (64 MiB) |
| `source.librdkafka_options` | `{}` |
| `source.acknowledgements.enabled` | `true` |

</details>

The sink, on either transport:

<details>
<summary>Sink keys</summary>

| Key | Default |
|---|---|
| `sink.transport` | `bus` |
| `sink.endpoint` | `http://dfe-loader:6000` |
| `sink.endpoint_tls` | - |
| `sink.allow_insecure_transport` | `false` |
| `sink.brokers` | `localhost:9092` |
| `sink.topic` | `""`, required on `bus` |
| `sink.key_field` | `""`, not applied |
| `sink.compression` | `zstd` |
| `sink.max_buffer_bytes` | `67108864` (64 MiB) |
| `sink.message_timeout_ms` | `300000` |
| `sink.librdkafka_options` | `{}` |

</details>

`source.statistics_interval_ms: 0` turns librdkafka statistics off, which leaves the lag that `/scaling/pressure` reads at zero. A direct source that holds acknowledgements caps the producer's `message.timeout.ms` at 15 s, unless `sink.librdkafka_options` sets it.

Kafka credentials and TLS take the same keys under `source` and under `sink`:

| Key | Default |
|---|---|
| `sasl.enabled` | `false` |
| `sasl.mechanism` | `scram_sha_512` |
| `sasl.username`, `sasl.password` | `""` |
| `tls.enabled` | `false` |
| `tls.skip_verify` | `false` |
| `tls.profile` | `cnsa2` |
| `tls.exception` | - |
| `tls.trust` | `native`, or `bundle` with `ca_paths` |
| `tls.ca_paths` | `[]` |
| `tls.client_cert_path`, `tls.client_key_path` | - |

Kafka takes no `tls.pin_sha256` or `tls.server_name`.

Each entry of `enrichment_tables` describes one table, and the list is empty by default:

| Key | Default |
|---|---|
| `name` | `""` |
| `key_columns` | `[]` |
| `path` | `""`, the flat form of a file table |
| `source.type` | - (`file`, `mmdb`, `stix` or `sqlite`) |
| `source.path` | - |
| `source.format` | `auto` (`csv`, `json` or `yaml`), `file` only |
| `source.query` | -, required for `sqlite` |
| `schema` | `{}` |
| `refresh.interval_secs` | -, at least 60 |
| `max_bytes` | - |

`schema` maps a column to `int`, `integer`, `float`, `bool`, `boolean`, `date`, `timestamp`, `date|<format>` or `timestamp|<format>`, and `asis`, `bytes` and `string` leave the text alone. Without it a CSV cell is a string. A table over `max_bytes` stops startup, and a reload over it keeps the rows the table has.

The dead-letter queue, which [Dead letters](../internals.md#dead-letters) explains:

<details>
<summary>Dead-letter queue keys</summary>

| Key | Default |
|---|---|
| `dlq.enabled` | `true` |
| `dlq.mode` | `cascade` (`fan_out`, `file_only`, `kafka_only`) |
| `dlq.queue_capacity` | `10000` |
| `dlq.batch_size` | `256` |
| `dlq.flush_interval_ms` | `100` |
| `dlq.max_payload_bytes` | `524288` (512 KiB) |
| `dlq.file.enabled` | `true` |
| `dlq.file.path` | `/var/spool/scalo/dlq` |
| `dlq.file.rotation` | `hourly` |
| `dlq.file.max_age_days` | - (30 under `stamped` naming) |
| `dlq.file.compress_rotated.codec` | `gzip` |
| `dlq.file.max_bytes` | - |
| `dlq.file.max_files` | - |
| `dlq.file.naming` | `stamped` |
| `dlq.file.durable` | `false` |
| `dlq.file.file_mode`, `dlq.file.dir_mode` | - |
| `dlq.kafka.enabled` | `true` |
| `dlq.kafka.routing` | `common` |
| `dlq.kafka.topic_suffix` | `.dlq` |
| `dlq.kafka.common_topic` | `dfe_transform_dlq` |
| `dlq.kafka.send_timeout_ms` | `5000` |

</details>

## Reload

With `--config`, `ConfigReloader` (file polling + SIGHUP) re-reads and re-validates the file and swaps `SharedConfig<HotConfig>`. A bad edit logs `Config reload failed, keeping current config` and counts in `config_reloads_total{result="error"}`, and the service keeps running. The reloadable subset has three fields, and the pipeline reads none of them:

| Field | Would control | State |
|---|---|---|
| `pipeline.batch_size` | Events per transform chunk | not applied, see below |
| `pipeline.batch_timeout_ms` | Max wait before flushing partial batch | not applied -- no such timer |
| `sink.key_field` | Kafka partition key path | not applied -- scalo-rs#78 |

The chunk size is `batch_processing.max_chunk_size`, a scalo section.

`config::INERT_SETTINGS` lists those three and `source.commit_interval_ms`, which the production Kafka profile leaves unread because librdkafka auto-commit is off and the engine commits after each sink ack. The wrapper warns at startup for each one a deployment has moved off its default.

The fields below are bound to connections, compiled programs, or server sockets set up at startup. Changing them needs a pod restart, and the chart rolls the pods: a config change alters the `checksum/config` annotation on the pod template.

| Field | Why |
|---|---|
| `pipeline.name` | The producer's `client.id` and the log fields. The consumer group is `source.group_id` |
| `source.*` | rdkafka consumer or Push listener: connection, subscription, auth, TLS, buffers |
| `sink.transport`, `sink.endpoint`, `sink.endpoint_tls` | The sink built at startup |
| `sink.brokers` | rdkafka producer connection |
| `sink.topic` | Output topic (changing mid-stream risks data loss) |
| `sink.compression` | rdkafka `compression.type` |
| `sink.sasl.*` / `sink.tls.*` | Security protocol |
| `sink.max_buffer_bytes` | rdkafka `queue.buffering.max.kbytes` |
| `sink.librdkafka_options` | librdkafka `ClientConfig` |
| `transforms.*` | VRL programs compiled at startup |
| `enrichment_tables` | Tables loaded at startup, and the compiled program checks its lookups against them |
| `dlq.*` | The dead-letter queue spawned at startup |

## Helm chart

No chart is committed here. At release, hyperi-ci runs the binary's `generate-artefacts` for the deployment contract and assembles a thin chart from it on the scalo-service library chart, at the version `release.helm.library` names in `.hyperi-ci.yaml`. Keep that version at the scalo version in `Cargo.toml`: a library renders the contract version its scalo release writes and no other.

To see the chart a release would ship, build the binary and run `hyperi-ci chart assemble --binary target/debug/dfe-transform-vrl --image ghcr.io/hyperi-io/dfe-transform-vrl:<tag>@sha256:<digest> --version <version>`. It prints the chart directory it wrote.

The ScaledObject scales on CPU alone, because `contract()` sets `KafkaLagTrigger::disabled()`. Consumer-group lag rises when a downstream stage breaks, and more replicas can't fix that. A deployment adds a trigger with the library's `keda.extraTriggers` value.

Rotating the Kafka credential doesn't roll the pods by default, because the env it lands in resolves at pod start. The library chart's `reload.enabled` and `reload.secrets` values add the Stakater Reloader annotations that roll them, on a cluster that runs Reloader.
