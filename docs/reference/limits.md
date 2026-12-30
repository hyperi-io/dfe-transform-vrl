# Limits on a record

The limits [dfe-transform-vrl](../architecture.md) puts on VRL function calls and grok patterns.

A function whose work or result can outgrow its input has a limit ([bounded.rs](../../src/engine/bounded.rs)). A call past its limit returns an error. A program that handles it (`??` or `, err =`) carries on with no dead letter. Otherwise the record is [dead-lettered or dropped](../internals.md#dead-letters).

vrl takes a handler only on a call that can fail by its own types. Because `split(string!(.v), ",")` can't, check `length()` before a call like it. A record over the JSON count as it arrives is always a dead letter.

## Input

The limit on each call's input:

| Limit | Calls |
|---|---|
| A JSON count of 750,000 | `parse_json`, grok's `json` filter and the record as it arrives |
| 1 MiB | `chunks`, `decode_mime_q`, `parse_cef`, `parse_csv`, `parse_groks`, `parse_influxdb`, `parse_linux_authorization`, `parse_query_string`, `parse_syslog`, `parse_tokens`, `parse_url`, `parse_xml`, `split`, `split_path` and `parse_aws_cloudwatch_log_subscription_message` (split a larger batch first) |
| 256 KiB | `parse_cbor`, `parse_yaml`, `parse_ruby_hash` and grok's `rubyhash` filter |
| 128 KiB | `parse_key_value`, `parse_logfmt` and grok's `keyvalue` filter |
| 64 KiB | `parse_grok` and `parse_regex_all` |
| 256 characters | a label of `encode_punycode` or `decode_punycode` that isn't plain ASCII or starts `xn--` |
| 93,750 top-level entries | `to_entries` |
| 93,750 values at any depth | `tag_types_externally` |
| 93,750 objects the keys make | `unflatten` and the grok filters |

The length for grok's `rubyhash` and `keyvalue` filters is of the text the filter gets, not the whole line. A grok filter counts the arrays its keys make as objects too, and each part `array(keyvalue)` or `array(querystring)` splits. The filters of one line share the count. `tag_types_externally` leaves nulls, objects and arrays out of its count.

The JSON count starts at 1 and adds 8 for each object, 2 for each array and 1 for each `,` and `:` outside strings. Text up to 46,875 bytes isn't counted. `parse_json` with `max_depth` counts its document twice. Inside grok's `array`, the `json` filter counts the marks in strings too.

## Built values, nesting and work

These fail when what they build would pass 32 MiB: `encode_json`, `encode_key_value`, `encode_logfmt`, `format_number`, `join`, `redact`, `replace`, `replace_with`, `sieve` and `unnest`. `redact` counts every string it gives back, and what each pattern writes before the next runs. `flatten` counts the keys it joins and `parse_influxdb` the measurement and tags once for each field. `parse_xml` counts the longer of `attr_prefix` and `text_key` once for each `<` and `=`. `parse_yaml` counts a document with an anchor and an alias, up to 32 MiB or 159 times its length, whichever is larger.

- `set`, `unflatten`, `parse_xml`, `parse_ruby_hash` and the grok filters nest at most 128 levels.
- `set` and the keys a grok filter reads as paths add at most 100,000 elements ahead of the ones they set.
- A document declares at most 4,096 XML namespaces. Each one in grok's `array(xml)` has the same limit. Line protocol makes at most 100,000 field and tag pairs a call.
- `parse_ruby_hash` and grok's `rubyhash` filter multiply the levels, counted as 8 at least, by the length. The result is at most 16 MiB, whatever `vrl.limit_scale` is.

Some limits are on work. `parse_cef` fails a line that is mostly spaces or `|`. `parse_yaml` fails a document whose `[` and `{` collections nest too deep for its length. `parse_xml` fails one with thousands of attributes on one element or of elements or prefixes under as many namespaces.

`set` and the grok keys fail a negative index too far ahead of an array's first element. That is 10,000 on an empty array and less on a long one.

## Grok pattern weights

A compiled grok pattern may weigh up to 32 MiB and a program's patterns 128 MiB together, both estimates of the memory a search needs. A program past either fails to compile and the error shows the call. Only the patterns [grippo takes](../internals.md#interfaces) are weighed. `vrl.limit_scale` leaves both weights as they are.

## `vrl.limit_scale`

`vrl.limit_scale` (1 by default, up to 16) is for a pod given more memory. It multiplies the limits in the first column:

| Scaled | Not scaled |
|---|---|
| The JSON count | Levels of nesting |
| The 1 MiB limits and the 256 KiB ones on `parse_cbor`, `parse_ruby_hash` and grok's `rubyhash` filter | The lengths for `parse_yaml`, `parse_grok`, `parse_regex_all` and key-value text |
| The 32 MiB a call builds | Label length, XML namespaces, field and tag pairs |
| The 93,750 limits | The work limits |
| 100,000 elements added to an array | A negative index's distance |

`parse_ruby_hash` and grok's `rubyhash` filter stop at 2 MiB whatever the scale, because depth times length has its own limit.

## Limits the program sets itself

These limits are on function calls. A program that repeats a string by a number from the record, or grows a list, text or object in a loop, has to limit that itself. Check the number first:

```vrl
count = to_int(.count) ?? 0
assert!(count >= 0 && count <= 100, message: "count out of range")
.line = "-" * count
```
