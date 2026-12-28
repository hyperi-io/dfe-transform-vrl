// Project:   dfe-transform-vrl
// File:      tests/integration/bounded_functions.rs
// Purpose:   The bounded vrl functions: their bounds, and vrl's own result below them
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each function `engine::bounded` swaps fails a record past its bound and
//! otherwise gives the vrl stdlib's result, its error text included.

use std::fmt::Write as _;

use dfe_transform_vrl::engine::runner::run_vrl;
use vrl::value::{ObjectMap, Value};

use crate::fuzz_bodies::grippo_compare::{compare, record, swapped};

fn text(s: impl Into<String>) -> Value {
    Value::from(s.into())
}

fn object<const N: usize>(fields: [(&str, Value); N]) -> Value {
    Value::Object(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
}

fn outcome(source: &str, v: Value) -> Result<Value, String> {
    run_vrl(&swapped(source), &mut record(v)).map_err(|e| e.to_string())
}

/// The most bytes one call builds.
const BYTES: usize = 32 << 20;

/// A marker no error may quote.
const MARK: &str = "kept-out-of-errors";

#[test]
fn each_bounded_function_fails_a_record_past_its_bound() {
    let path = Value::Array(vec![text("a"); 129]);
    let cases = [
        (
            ".x = parse_ruby_hash!(.v)",
            text(hashed(65, (16 << 20) / 65 + 1)),
            "depth times length",
        ),
        (
            r#".x = unflatten!(.v, "")"#,
            object([("a", text(MARK))]),
            "must not be empty",
        ),
        (
            ".x = unflatten!(.v)",
            object([(&["a"; 129].join("."), text(MARK))]),
            "levels of nesting",
        ),
        (
            ".x = set!({}, .v.path, .v.data)",
            object([("path", path), ("data", text(MARK))]),
            "levels of nesting",
        ),
        (
            ".x = set!([], [.v.i], .v.data)",
            object([("i", Value::Integer(100_001)), ("data", text(MARK))]),
            "elements added",
        ),
        (
            ".x = parse_ruby_hash!(.v)",
            text(format!(
                "{}\"{MARK}\"{}",
                "{a=>".repeat(129),
                "}".repeat(129)
            )),
            "levels of nesting",
        ),
        (
            ".x = parse_xml!(.v)",
            text(format!("{}{MARK}{}", "<a>".repeat(129), "</a>".repeat(129))),
            "levels of nesting",
        ),
        (
            ".x = replace!(.v.a, \"a\", .v.w)",
            object([("a", text("a".repeat(4097))), ("w", text("b".repeat(8192)))]),
            "larger than",
        ),
        (
            ".x = join!(.v.a, .v.s)",
            object([
                ("a", Value::Array(vec![text(""); 4098])),
                ("s", text("b".repeat(8192))),
            ]),
            "larger than",
        ),
        (". = unnest!(.v.a)", padded_array(), "larger than"),
        (
            ".x = format_number!(1.5, scale: .v)",
            Value::Integer(BYTES as i64 - 1),
            "larger than",
        ),
    ];
    assert_each_fails(cases);
}

/// Each case fails with the bound's own text, and its error quotes nothing from
/// the record.
fn assert_each_fails<const N: usize>(cases: [(&str, Value, &str); N]) {
    let mut wrong = Vec::new();
    for (source, v, want) in cases {
        match outcome(source, v) {
            Ok(_) => wrong.push(format!("{source}: no bound")),
            Err(error) if !error.contains(want) || error.contains(MARK) => {
                wrong.push(format!("{source}: {error}"));
            }
            Err(_) => {}
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `open` and `close` around the marker, one level past the depth bound.
fn nested(open: &str, close: &str, levels: usize) -> String {
    format!("{}\"{MARK}\"{}", open.repeat(levels), close.repeat(levels))
}

const CEF_HEAD: &str = "CEF:0|a|b|c|d|e|f| k=";
const MIME_HEAD: &str = "=?utf-8?Q?a?=";

/// `head` filled out to `len` bytes.
fn sized(head: &str, len: usize) -> String {
    let fill = len - head.len() - MARK.len();
    format!("{head}{MARK}{}", "x".repeat(fill))
}

/// A hash literal `levels` deep and `len` bytes long.
fn hashed(levels: usize, len: usize) -> String {
    let (open, close) = ("{a=>".repeat(levels), "}".repeat(levels));
    let fill = len - open.len() - close.len() - MARK.len() - 2;
    format!("{open}\"{MARK}{}\"{close}", "x".repeat(fill))
}

/// `levels` keys joined into one dotted key.
fn dotted(levels: usize) -> String {
    vec!["a"; levels].join(".")
}

/// Line protocol with `fields` fields and `tag` as its one tag's value.
fn line(tag: &str, fields: usize) -> String {
    let fields: Vec<String> = (0..fields).map(|i| format!("f{i}=1")).collect();
    format!("m,t={tag} {}", fields.join(","))
}

/// Line protocol with `count` tags and `count` fields.
fn square(count: usize) -> String {
    let tags: Vec<String> = (0..count).map(|i| format!(",t{i}=a")).collect();
    let tags = tags.concat();
    let fields: Vec<String> = (0..count).map(|i| format!("f{i}=1")).collect();
    format!("m{tags} {}", fields.join(","))
}

/// `count` namespace declarations on one element.
fn namespaced(count: usize) -> String {
    let declared: Vec<String> = (0..count).map(|i| format!(" xmlns:a{i}=\"u\"")).collect();
    format!("<r{}>{MARK}</r>", declared.concat())
}

#[test]
fn each_grok_filter_and_line_protocol_call_fails_a_record_past_its_bound() {
    assert_each_fails([
        (
            r#".x = parse_groks!(.v, ["%{data::xml}"])"#,
            text(nested("<a>", "</a>", 129)),
            "levels of nesting",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::rubyhash}"])"#,
            text(nested("{a=>", "}", 129)),
            "levels of nesting",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::rubyhash}"])"#,
            text(hashed(65, (16 << 20) / 65 + 1)),
            "depth times length",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::array(rubyhash)}"])"#,
            text(format!("[{}]", hashed(65, (16 << 20) / 65))),
            "depth times length",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::array(xml)}"])"#,
            text(format!("[{}]", nested("<a>", "</a>", 129))),
            "levels of nesting",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            text(format!("{{\"{}\":\"{MARK}\"}}", dotted(129))),
            "levels of nesting",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::keyvalue}"])"#,
            text(format!("{}={MARK}", dotted(129))),
            "levels of nesting",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::querystring}"])"#,
            text(format!("{}={MARK}", dotted(129))),
            "levels of nesting",
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data::keyvalue("=", "\".")}'])"#,
            text(format!("a.{}={MARK}", "\"a\"".repeat(128))),
            "levels of nesting",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            text(format!("{{\"a[100001]\":\"{MARK}\"}}")),
            "elements added",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::keyvalue}"])"#,
            text(format!("\"a[100001]\"={MARK}")),
            "elements added",
        ),
        (
            ".x = parse_xml!(.v)",
            text(namespaced(4097)),
            "namespaces declared",
        ),
        (
            ".x = parse_influxdb!(.v)",
            text(square(317)),
            "field and tag pairs",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::array(xml)}"])"#,
            text(format!("[{}]", namespaced(4097))),
            "larger than",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::array(json)}"])"#,
            text(format!("[{}]", ",".repeat(VALUES - 1))),
            "values",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::array(querystring)}"])"#,
            text(format!("[{}]", ",".repeat(OBJECTS))),
            "objects",
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data::array("[]", ";", querystring)}'])"#,
            text(format!("[{}]", ";".repeat(OBJECTS))),
            "objects",
        ),
        (
            ".x = parse_influxdb!(.v)",
            text(square(317).replacen("t0=a", r"t0=a\ b", 1)),
            "field and tag pairs",
        ),
        (
            ".x = parse_influxdb!(.v)",
            text(line(&"b".repeat(65_536), 512)),
            "larger than",
        ),
    ]);
}

/// The longest text one parse takes.
const TEXT: usize = 1 << 20;
/// The longest text `parse_cbor`, `parse_yaml` and a hash literal take.
const TREE_TEXT: usize = 256 << 10;
/// The longest text `parse_key_value`, `parse_logfmt` and grok's `keyvalue` take.
const PAIR_TEXT: usize = 128 << 10;
/// The longest text `parse_regex_all` and `parse_grok` take.
const MATCH_TEXT: usize = 64 << 10;

/// `head`, then `x` out to `len` bytes, then `tail`.
fn filled(head: &str, len: usize, tail: &str) -> Value {
    let fill = len - head.len() - tail.len();
    text(format!("{head}{}{tail}", "x".repeat(fill)))
}

/// A program, the longest value it takes, and a value of a given length.
type Limited = (&'static str, usize, fn(usize) -> Value);

const LIMITED: [Limited; 25] = [
    (".x = chunks!(.v, 1024)", TEXT, |n| filled("", n, "")),
    (".x = decode_mime_q!(.v)", TEXT, |n| {
        text(sized(MIME_HEAD, n))
    }),
    (
        ".x = parse_aws_cloudwatch_log_subscription_message!(.v)",
        TEXT,
        |n| {
            let head = concat!(
                r#"{"messageType":"DATA_MESSAGE","owner":"o","logGroup":"g","logStream":"s","#,
                r#""subscriptionFilters":["f"],"#,
                r#""logEvents":[{"id":"1","timestamp":0,"message":""#
            );
            filled(head, n, r#""}]}"#)
        },
    ),
    (".x = parse_cbor!(.v)", TREE_TEXT, |n| {
        let mut string = vec![0x7a];
        string.extend(u32::try_from(n - 5).unwrap_or(u32::MAX).to_be_bytes());
        string.resize(n, b'x');
        Value::Bytes(string.into())
    }),
    (".x = parse_cef!(.v)", TEXT, |n| text(sized(CEF_HEAD, n))),
    (".x = parse_csv!(.v)", TEXT, |n| filled("", n, "")),
    (
        r#".x = parse_grok!(.v, "%{GREEDYDATA:m}")"#,
        MATCH_TEXT,
        |n| filled("", n, ""),
    ),
    (r#".x = parse_groks!(.v, ["%{GREEDYDATA:m}"])"#, TEXT, |n| {
        filled("", n, "")
    }),
    (r#".x = parse_groks!(.v, ["%{data::json}"])"#, TEXT, |n| {
        filled(r#"{"a":""#, n, r#""}"#)
    }),
    (
        r#".x = parse_groks!(.v, ["%{data::keyvalue}"])"#,
        PAIR_TEXT,
        |n| filled("a=", n, ""),
    ),
    (
        r#".x = parse_groks!(.v, ["%{data::rubyhash}"])"#,
        TREE_TEXT,
        |n| filled("{a=>\"", n, "\"}"),
    ),
    (".x = parse_influxdb!(.v)", TEXT, |n| {
        filled("m,t=", n, " v=1")
    }),
    (".x = parse_key_value!(.v)", PAIR_TEXT, |n| {
        filled("a=", n, "")
    }),
    (".x = parse_logfmt!(string!(.v))", PAIR_TEXT, |n| {
        filled("a=", n, "")
    }),
    (".x = parse_query_string!(.v)", TEXT, |n| {
        filled("a=", n, "")
    }),
    (".x = parse_regex_all!(.v, r'a')", MATCH_TEXT, |n| {
        filled("", n, "")
    }),
    (".x = parse_ruby_hash!(.v)", TREE_TEXT, |n| {
        filled("{a=>\"", n, "\"}")
    }),
    (".x = parse_syslog!(.v)", TEXT, |n| {
        filled("<13>1 2020-01-01T00:00:00Z h a 1 m - ", n, "")
    }),
    (".x = parse_tokens!(.v)", TEXT, |n| filled("", n, "")),
    (".x = parse_url!(.v)", TEXT, |n| {
        filled("http://h/?a=", n, "")
    }),
    (".x = parse_xml!(.v)", TEXT, |n| filled("<r>", n, "</r>")),
    (".x = parse_yaml!(.v)", TREE_TEXT, |n| filled("a: ", n, "")),
    (r#".x = split!(.v, ",")"#, TEXT, |n| filled("", n, "")),
    (".x = split!(del(.v), r',')", TEXT, |n| filled("", n, "")),
    (".x = split_path(string!(.v))", TEXT, |n| filled("", n, "")),
];

/// A limit on the length of the value one call parses, at it and one past it.
#[test]
fn each_parser_takes_a_value_at_its_length_limit_and_fails_one_past_it() {
    on_worker_stack(|| {
        let mut wrong = Vec::new();
        for (source, most, record) in LIMITED {
            if let Err(error) = outcome(source, record(most)) {
                wrong.push(format!("{source} at its limit: {error}"));
            }
            match outcome(source, record(most + 1)) {
                Ok(_) => wrong.push(format!("{source} past its limit")),
                Err(error) if !error.contains("longer than") => {
                    wrong.push(format!("{source} past its limit: {error}"));
                }
                Err(_) => {}
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}

/// The most values one JSON document holds, where an object counts as 8.
const VALUES: usize = 750_000;

/// A limit on the values one JSON document holds, at it and one past it.
#[test]
fn json_is_taken_to_its_value_limit_and_no_further() {
    let zeros: fn(usize) -> Value = |n| text(format!("[{}]", vec!["0"; n].join(",")));
    let objects: fn(usize) -> Value = |n| text(format!("{{\"a\":[{}]}}", vec!["{}"; n].join(",")));
    let cases = [
        (".x = parse_json!(.v)", VALUES - 2, zeros),
        // A call with `max_depth` counts its document twice.
        (
            ".x = parse_json!(string!(.v), max_depth: 1)",
            VALUES / 2 - 2,
            zeros,
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            (VALUES - 11) / 9,
            objects,
        ),
    ];
    on_worker_stack(move || {
        for (source, most, record) in cases {
            let at = outcome(source, record(most));
            assert!(at.is_ok(), "{source}: {at:?}");
            let past = outcome(source, record(most + 1));
            assert!(
                past.as_ref().is_err_and(|e| e.contains("values")),
                "{source}: {past:?}"
            );
        }
    });
}

const OBJECTS: usize = 93_750;

/// Keys that make ten objects each, to the limit, and `past` that make one more each.
fn deep_keys(past: usize) -> Vec<String> {
    let ten = ".a".repeat(10);
    (0..OBJECTS / 10)
        .map(|i| format!("k{i}{ten}"))
        .chain((0..past).map(|i| format!("z{i}.a")))
        .collect()
}

#[test]
fn keys_make_objects_to_the_limit_and_no_further() {
    let map: fn(usize) -> Value = |past| {
        let fields = deep_keys(past)
            .into_iter()
            .map(|k| (k.into(), Value::from(0)));
        Value::Object(fields.collect())
    };
    let json: fn(usize) -> Value = |past| {
        let fields: Vec<String> = deep_keys(past)
            .iter()
            .map(|k| format!("\"{k}\":0"))
            .collect();
        text(format!("{{{}}}", fields.join(",")))
    };
    let cases = [
        (".x = unflatten!(.v)", map),
        (r#".x = parse_groks!(.v, ["%{data::json}"])"#, json),
    ];
    on_worker_stack(move || {
        for (source, value) in cases {
            let at = outcome(source, value(0));
            assert!(at.is_ok(), "{source}: {at:?}");
            let past = outcome(source, value(1));
            assert!(
                past.as_ref().is_err_and(|e| e.contains("objects")),
                "{source}: {past:?}"
            );
        }
    });
}

#[test]
fn entries_are_made_to_the_limit_and_no_further() {
    let zeros: fn(usize) -> Value = |n| Value::Array(vec![Value::from(0); n]);
    let json: fn(usize) -> Value = |n| text(format!("[{}]", vec!["0"; n].join(",")));
    let cases = [
        (".x = to_entries!(.v)", zeros),
        (".x = to_entries(array!(.v))", zeros),
        (".x = tag_types_externally(.v)", zeros),
        (".x = tag_types_externally(parse_json!(.v))", json),
    ];
    on_worker_stack(move || {
        for (source, value) in cases {
            let at = outcome(source, value(OBJECTS));
            assert!(at.is_ok(), "{source}: {at:?}");
            let past = outcome(source, value(OBJECTS + 1));
            assert!(
                past.as_ref().is_err_and(|e| e.contains("objects")),
                "{source}: {past:?}"
            );
        }
    });
}

/// A program can handle the length error as any other the function returns.
#[test]
fn a_program_can_handle_a_batch_that_is_too_long() {
    let source = "_, err = parse_aws_cloudwatch_log_subscription_message(.v)\nerr";
    let past = outcome(source, filled("", TEXT + 1, ""));
    let error = past.expect("the program handles the error");
    assert!(error.to_string().contains("longer than"), "{error}");
}

/// Past the count of element starts, the parser's own depth decides, and each
/// `keyvalue` key is counted apart.
#[test]
fn each_call_takes_a_record_its_count_alone_would_fail() {
    let shallow = format!("{}<b/><b/>{}", "<a>".repeat(127), "</a>".repeat(127));
    let wide = format!("<r>{}</r>", "<a>1</a>".repeat(200));
    let shared = (0..OBJECTS - 2)
        .map(|i| (format!("p.q.r.k{i}").into(), Value::from(0)))
        .collect();
    let no_tags = line("a", 1000).replacen(",t=a", "", 1);
    let addresses: Vec<String> = (0..60).map(|i| format!("k{i}=10.0.0.1")).collect();
    let cases = [
        (
            r#".x = parse_groks!(.v, [s'%{data::keyvalue("=", "", "", ",")}'])"#,
            text(addresses.join(",")),
        ),
        (".x = unflatten!(.v)", Value::Object(shared)),
        (".x = parse_xml!(.v)", text(shallow)),
        (".x = parse_xml!(.v)", text(wide.clone())),
        (r#".x = parse_groks!(.v, ["%{data::xml}"])"#, text(wide)),
        (
            r#".x = parse_groks!(.v, ["%{data::array(querystring)}"])"#,
            text(format!("[q={}]", "word ".repeat(OBJECTS))),
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data::array("[]", ";", querystring)}'])"#,
            text(format!("[q={};r=1]", ",".repeat(OBJECTS))),
        ),
        (".x = parse_influxdb!(.v)", text(no_tags)),
        (
            ".x = replace!(.v, r'z+', \"$1$2$3\")",
            text("a".repeat(BYTES / 3)),
        ),
        (
            ".x = replace!(.v, \"z\", \"$1$2$3\")",
            text("a".repeat(BYTES / 3)),
        ),
    ];
    on_worker_stack(move || {
        for (source, v) in cases {
            let result = outcome(source, v);
            assert!(result.is_ok(), "{source}: {result:?}");
        }
    });
}

#[test]
fn each_bounded_function_takes_a_record_at_its_bound() {
    let cases: [(&str, Value); 13] = [
        (".x = parse_ruby_hash!(.v)", text(hashed(64, TREE_TEXT))),
        (
            r#".x = parse_groks!(.v, ["%{data::xml}"])"#,
            text(format!("{}1{}", "<a>".repeat(128), "</a>".repeat(128))),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::rubyhash}"])"#,
            text(format!("{}1{}", "{a=>".repeat(128), "}".repeat(128))),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            text(format!("{{\"{}\":1}}", dotted(128))),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::keyvalue}"])"#,
            text(format!("{}=1", dotted(128))),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            text("{\"a[99999]\":1}"),
        ),
        (".x = parse_influxdb!(.v)", text(square(316))),
        (".x = parse_xml!(.v)", text(namespaced(4096))),
        (
            ".x = unflatten!(.v)",
            object([(&["a"; 128].join("."), Value::Integer(1))]),
        ),
        (".x = set!({}, .v, 1)", Value::Array(vec![text("a"); 128])),
        (".x = set!([], [.v], 1)", Value::Integer(100_000)),
        (
            ".x = parse_ruby_hash!(.v)",
            text(format!("{}1{}", "{a=>".repeat(128), "}".repeat(128))),
        ),
        (
            ".x = parse_xml!(.v)",
            text(format!("{}1{}", "<a>".repeat(128), "</a>".repeat(128))),
        ),
    ];
    on_worker_stack(move || {
        for (source, v) in cases {
            let result = outcome(source, v);
            assert!(result.is_ok(), "{source}: {result:?}");
        }
    });
}

/// Run `test` on a Tokio worker's stack.
fn on_worker_stack(test: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(test)
        .expect("spawn the thread")
        .join()
        .expect("the thread must return");
}

/// The bounds cover a whole call.
#[test]
fn the_bounds_hold_across_one_call() {
    let key = ["a"; 100].join(".");
    let nested = object([(&key, object([(&key, text(MARK))]))]);
    let cases = [
        (".x = unflatten!(.v)", nested, "levels of nesting"),
        (
            ".x = set!([], .v, 1)",
            Value::Array(vec![Value::Integer(60_000); 2]),
            "elements added",
        ),
    ];
    on_worker_stack(move || assert_each_fails(cases));
}

/// An event past the byte bound once each element of `a` has a copy of it.
fn padded_array() -> Value {
    object([
        ("a", Value::Array(vec![Value::Integer(1); 512])),
        ("pad", text("b".repeat(64 * 1024))),
    ])
}

/// A result of the most bytes one call builds is given, and one byte more fails.
#[test]
fn a_result_is_built_to_the_byte_bound_and_no_further() {
    let sized: fn(usize) -> Value = |n| text("b".repeat(n));
    let cases = [
        (".x = join!([.v, .v])", BYTES / 2, sized),
        (
            ".x = format_number!(1.5, scale: .v)",
            BYTES - 2,
            (|n| Value::Integer(n as i64)) as fn(usize) -> Value,
        ),
        (
            ".x = format_number!(1234, grouping_separator: .v)",
            BYTES - 4,
            sized,
        ),
        (
            ".x = format_number!(1.5, decimal_separator: .v)",
            BYTES - 2,
            sized,
        ),
    ];
    for (source, most, value) in cases {
        let at = outcome(source, value(most)).map(|_| ());
        assert_eq!(at, Ok(()), "{source}");
        let past = outcome(source, value(most + 1)).map(|_| ());
        assert!(
            past.as_ref().is_err_and(|e| e.contains("larger than")),
            "{source}: {past:?}"
        );
    }
}

/// An object past the byte bound once its keys are joined.
fn under_a_long_key() -> Value {
    let leaves: ObjectMap = (0..8_192)
        .map(|i| (i.to_string().into(), text(MARK)))
        .collect();
    object([(&"k".repeat(4096), Value::Object(leaves))])
}

/// A YAML document past the byte bound.
fn aliased() -> Value {
    let aliases = ["*a"; 512].join(",");
    text(format!(
        "a: &a \"{MARK}{}\"\nb: [{aliases}]",
        "x".repeat(64 * 1024)
    ))
}

/// A YAML document past the byte bound in its keys.
fn aliased_keys() -> Value {
    let maps = ["{*a : 1}"; 512].join(",");
    text(format!("a: &a 1.{}\nb: [{maps}]", "0".repeat(64 * 1024)))
}

#[test]
fn each_function_that_copies_fails_an_event_past_the_byte_bound() {
    let sieved = object([
        ("a", text("ab".repeat(4097))),
        ("w", text("b".repeat(8192))),
    ]);
    let cases = [
        (
            ".x = parse_xml!(.v.a, text_key: string!(.v.w), always_use_text_key: true)",
            object([
                ("a", text(format!("<r>{}</r>", "<a>1</a>".repeat(2048)))),
                ("w", text("k".repeat(8192))),
            ]),
            "larger than",
        ),
        (
            ".x = parse_xml!(.v.a, attr_prefix: string!(.v.w))",
            object([
                ("a", text(format!("<r>{}</r>", "<a b=\"1\"/>".repeat(2048)))),
                ("w", text("k".repeat(8192))),
            ]),
            "larger than",
        ),
        (
            ".x = replace!(.v, r'.+', \"$0$0$0$0$0$0$0$0$0$0\")",
            text("a".repeat(BYTES / 11 + 1)),
            "larger than",
        ),
        (
            ".x = format_number!(1.5, decimal_separator: .v)",
            Value::Bytes(vec![0xff; BYTES / 3 + 1].into()),
            "larger than",
        ),
        (
            ".x = format_number!(1234.5, grouping_separator: .v, decimal_separator: .v)",
            text("b".repeat(BYTES / 2)),
            "larger than",
        ),
        (
            ".x = encode_logfmt(object!(.v))",
            object([("a", text("\"".repeat(BYTES / 2)))]),
            "larger than",
        ),
        (
            ".x = encode_key_value(object!(.v))",
            object([("a", text("\n".repeat(BYTES / 3)))]),
            "larger than",
        ),
        (
            ".x = flatten(object!(.v))",
            under_a_long_key(),
            "larger than",
        ),
        ("x = .v\n. = unnest!(x.a)", padded_array(), "larger than"),
        (". = unnest!(object!(.v).a)", padded_array(), "larger than"),
        (
            ". = unnest!({\"a\": .v.a, \"pad\": .v.pad}.a)",
            padded_array(),
            "larger than",
        ),
        (
            ".x = encode_logfmt(object!(.v))",
            under_a_long_key(),
            "larger than",
        ),
        (
            ".x = encode_key_value(object!(.v))",
            under_a_long_key(),
            "larger than",
        ),
        (".x = parse_yaml!(.v)", aliased(), "larger than"),
        (".y = parse_yaml!(.v)", aliased_keys(), "larger than"),
        (
            ".x = sieve!(.v.a, r'a', replace_single: string!(.v.w))",
            sieved,
            "larger than",
        ),
    ];
    assert_each_fails(cases);
}

#[test]
fn zip_of_no_arrays_is_empty() {
    for source in [".x = zip!(.v)", ".x = zip(array!(.v))"] {
        assert_eq!(
            outcome(source, Value::Array(Vec::new())),
            Ok(Value::Array(Vec::new())),
            "{source}"
        );
    }
}

/// A seeded xorshift64, so a failing record replays.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }

    fn pick(&mut self, parts: &[&str]) -> String {
        parts[self.below(parts.len())].to_owned()
    }

    /// Up to `max` picks from `parts`, joined.
    fn joined(&mut self, parts: &[&str], max: usize) -> String {
        let len = self.below(max + 1);
        (0..len).map(|_| self.pick(parts)).collect()
    }

    fn scalar(&mut self) -> Value {
        match self.below(6) {
            0 => Value::Null,
            1 => Value::Boolean(self.below(2) == 0),
            2 => Value::Integer(self.below(20) as i64 - 5),
            3 => Value::from_f64_or_zero(self.below(2000) as f64 / 8.0 - 50.0),
            _ => text(self.joined(&["a", "b", ".", "_", "1", "é", " "], 6)),
        }
    }

    fn array(&mut self, depth: usize) -> Value {
        Value::Array((0..self.below(4)).map(|_| self.value(depth)).collect())
    }

    fn map(&mut self, depth: usize) -> ObjectMap {
        (0..self.below(5))
            .map(|_| {
                let key = self.joined(&["a", "b", ".", ".", "_"], 5);
                (key.into(), self.value(depth))
            })
            .collect()
    }

    /// A value no more than `depth` containers deep.
    fn value(&mut self, depth: usize) -> Value {
        match self.below(if depth == 0 { 1 } else { 4 }) {
            1 => self.array(depth - 1),
            2 => Value::Object(self.map(depth - 1)),
            _ => self.scalar(),
        }
    }

    /// Markup or a hash literal, sometimes well formed.
    fn document(&mut self, depth: usize, open: &str, close: &str) -> String {
        let mut doc = String::new();
        let deep = self.below(depth);
        for _ in 0..deep {
            doc.push_str(open);
        }
        let _ = write!(doc, "{}", self.below(100));
        for _ in 0..deep {
            doc.push_str(close);
        }
        if self.below(3) == 0 {
            doc.push_str(&self.joined(
                &[
                    "<", ">", "/", "a", "{", "}", "[", "]", "\"", "'", "=>", ",", ":", "\\", "!--",
                    "?",
                ],
                8,
            ));
        }
        doc
    }
}

fn delimited(r: &mut Rng) -> Value {
    object([
        ("o", Value::Object(r.map(2))),
        ("k", text(r.pick(&["=", ":", "", " "]))),
        ("f", text(r.pick(&[" ", ",", ";;"]))),
    ])
}

fn yaml(r: &mut Rng) -> Value {
    text(r.joined(
        &[
            "a: &x 1\n",
            "b: &y [2, c]\n",
            "c: *x\n",
            "d: *y\n",
            "- ",
            "e: '*'\n",
            "*z",
            "f: !t 1\n",
            "{",
            "}",
            "[",
            "]",
            ": ",
            "\n",
            "  ",
            "3",
            "\u{feff}",
        ],
        7,
    ))
}

fn replacing(r: &mut Rng) -> Value {
    object([
        ("a", text(r.joined(&["a", "b", "1", "é", "."], 12))),
        ("p", text(r.joined(&["$", "x", "é"], 3))),
        ("w", text(r.joined(&["y", "é"], 4))),
    ])
}

/// Keys that read as paths, plain ones and ones that don't parse.
const KEYS: [&str; 8] = ["a", "b", ".", ".", "_", "[1]", "[-2]", "["];

fn json_object(r: &mut Rng) -> Value {
    let mut map = r.map(2);
    for _ in 0..r.below(3) {
        map.insert(r.joined(&KEYS, 4).into(), r.value(2));
    }
    text(serde_json::to_string(&Value::Object(map)).unwrap_or_default())
}

/// Pairs in the form `keyvalue` and `querystring` read, `between` them.
fn pairs(r: &mut Rng, between: &str) -> Value {
    let pairs: Vec<String> = (0..r.below(4))
        .map(|_| {
            let key = r.joined(&["a", "b", ".", "[1]", "[", "\"", " "], 4);
            format!("{key}={}", r.joined(&["x", "1", ".", "[2]", "\""], 3))
        })
        .collect();
    text(pairs.join(between))
}

fn line_protocol(r: &mut Rng) -> Value {
    let lines: Vec<String> = (0..=r.below(3))
        .map(|_| {
            let head = r.pick(&["m", "m,t=1", "m,t=a\\ b,u=2", "# m", ""]);
            let field = r.pick(&["f=1", "g=2i", "h=true", "s=\"x\ny\"", "k=", "f"]);
            let more = r.joined(&[",i=3", ",j=4u", " 1590488773254420000", " "], 2);
            format!("{head} {field}{more}")
        })
        .collect();
    text(lines.join("\n"))
}

fn cef_line(r: &mut Rng) -> Value {
    let head = r.pick(&[
        CEF_HEAD,
        "x CEF:1|v|p|1|2|n|5| ",
        "CEF:0|a|",
        "CEF:0\\q",
        "",
    ]);
    let parts = [
        "a",
        " ",
        "=",
        "|",
        "\\",
        "\\=",
        " cs1Label=l cs1=x",
        "\"",
        "\n",
    ];
    text(format!("{head}{}", r.joined(&parts, 6)))
}

fn mime_words(r: &mut Rng) -> Value {
    let parts = [
        "=?", "?=", "?", "utf-8", "bogus", "Q", "B", "a", "=41", "_", " ",
    ];
    text(r.joined(&parts, 8))
}

fn url(r: &mut Rng) -> Value {
    let scheme = r.pick(&["http", "https", "ftp", "x", ""]);
    let host = r.pick(&["h", "u:p@h.example", "10.0.0.1", "[::1]", ""]);
    let port = r.pick(&["", ":80", ":8443", ":x"]);
    let path = r.joined(&["/", "a", "?", "k=v", "&", "#f", "%20", "é"], 6);
    text(format!("{scheme}://{host}{port}/{path}"))
}

/// One CBOR item, sometimes cut short.
fn cbor(r: &mut Rng, depth: usize, out: &mut Vec<u8>) {
    match r.below(if depth == 0 { 5 } else { 8 }) {
        0 => out.push(r.below(24) as u8),
        1 => out.push(0x20 + r.below(24) as u8),
        2 => out.extend([0x62, b'a', b'b']),
        3 => out.push(0xf4 + r.below(3) as u8),
        4 => out.extend([0xf9, 0x3e, 0x00]),
        5 => {
            let items = r.below(4);
            out.push(0x80 + items as u8);
            for _ in 0..items {
                cbor(r, depth - 1, out);
            }
        }
        6 => {
            out.extend([0xa1, 0x61, b'k']);
            cbor(r, depth - 1, out);
        }
        _ => out.push(0x9b),
    }
}

fn cloudwatch(r: &mut Rng) -> Value {
    let events: Vec<String> = (0..r.below(4))
        .map(|i| {
            format!(
                r#"{{"id":"{i}","timestamp":{},"message":"m"}}"#,
                r.below(9_999)
            )
        })
        .collect();
    let kind = r.pick(&["DATA_MESSAGE", "CONTROL_MESSAGE", "OTHER"]);
    let owner = r.pick(&[r#""owner":"o","#, ""]);
    text(format!(
        r#"{{"messageType":"{kind}",{owner}"logGroup":"g","logStream":"s","subscriptionFilters":["f"],"logEvents":[{}]}}"#,
        events.join(",")
    ))
}

fn syslog(r: &mut Rng) -> Value {
    let head = r.pick(&[
        "<13>1 2020-01-01T00:00:00Z h a 1 m ",
        "<34>Oct 11 2020 22:14:15 h su: ",
        "<999>1 ",
        "",
    ]);
    let data = r.pick(&["- ", "[a@1 b=\"c\"] ", "[a@1 b=\"c", ""]);
    text(format!(
        "{head}{data}{}",
        r.joined(&["a", " ", "é", ":", "["], 5)
    ))
}

const RECORDS: usize = 4_000;

#[test]
#[expect(
    clippy::literal_string_with_formatting_args,
    reason = "grok's %{NAME:field} is not a Rust format argument"
)]
fn below_the_bounds_each_function_gives_the_stdlib_result() {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let mut programs: Vec<(&str, Vec<Value>)> = Vec::new();
    let mut inputs = |source, mut make: Box<dyn FnMut(&mut Rng) -> Value>, rng: &mut Rng| {
        programs.push((source, (0..RECORDS).map(|_| make(rng)).collect()));
    };

    // At least one array: the empty case has its own test.
    for source in [".x = zip!(.v)", ".x, .e = zip(.v)", ".x = zip!(array!(.v))"] {
        inputs(
            source,
            Box::new(|r| {
                Value::Array(
                    (0..=r.below(3))
                        .map(|_| {
                            if r.below(8) == 0 {
                                r.scalar()
                            } else {
                                r.array(1)
                            }
                        })
                        .collect(),
                )
            }),
            &mut rng,
        );
    }
    inputs(
        ".x = zip!(.v.a, .v.b)",
        Box::new(|r| object([("a", r.value(2)), ("b", r.value(2))])),
        &mut rng,
    );
    for source in [
        ".x = unflatten!(.v)",
        r#".x = unflatten!(.v, "_")"#,
        ".x = unflatten!(.v, recursive: false)",
        r#".x = unflatten!(.v, "..")"#,
    ] {
        inputs(source, Box::new(|r| Value::Object(r.map(3))), &mut rng);
    }
    inputs(
        ".x, .e = set(.v.value, .v.path, .v.data)",
        Box::new(|r| {
            let path = (0..r.below(4))
                .map(|_| match r.below(8) {
                    0 => r.scalar(),
                    1..=3 => Value::Integer(r.below(9) as i64 - 4),
                    _ => text(r.pick(&["a", "b", ""])),
                })
                .collect();
            let value = if r.below(2) == 0 {
                Value::Object(r.map(2))
            } else {
                r.array(2)
            };
            object([
                ("value", value),
                ("path", Value::Array(path)),
                ("data", r.value(2)),
            ])
        }),
        &mut rng,
    );
    for source in [
        ".x = replace!(.v.a, .v.p, .v.w)",
        ".x = replace!(.v.a, .v.p, .v.w, count: .v.c)",
        r".x = replace!(.v.a, r'(a|b)(?P<n>1)?', .v.w, count: .v.c)",
        r#".x = replace!(.v.a, "a", "$1-")"#,
        r#".x = replace!(string!(.v.a), r'(a|b)', "{{\"\\n$1}'", count: 2)"#,
        r#".x = replace!({ .o = 1; .v.a }, { .n = .o; .o = 2; r'a' }, { .m = .o; .o = 3; .v.w }, count: { .c = .o; .o = 4; .v.c })"#,
        r#".x = split!({ .o = 1; .v.a }, { .n = .o; .o = 2; .v.p }, limit: { .m = .o; .o = 3; 2 })"#,
        r".x = parse_regex_all!({ .o = 1; .v.a }, { .n = .o; .o = 2; r'(a)' }, numeric_groups: { .m = .o; .o = 3; true })",
        r#".x = parse_grok!(string!(.v.a), "%{WORD:w}[\"'.{}]*%{GREEDYDATA:rest}")"#,
        r#".x = parse_grok!(.v.a, "%{WORD:w}")"#,
    ] {
        inputs(
            source,
            Box::new(|r| {
                object([
                    ("a", text(r.joined(&["a", "b", "1", "é", "."], 12))),
                    ("p", text(r.joined(&["a", "b", "1"], 2))),
                    (
                        "w",
                        text(r.joined(&["$", "1", "0", "n", "{", "}", "x", "é"], 6)),
                    ),
                    ("c", Value::Integer(r.below(5) as i64 - 2)),
                ])
            }),
            &mut rng,
        );
    }
    for source in [".x = join!(.v.a)", ".x = join!(.v.a, .v.s)"] {
        inputs(
            source,
            Box::new(|r| {
                let items = (0..r.below(5))
                    .map(|_| {
                        if r.below(10) == 0 {
                            r.scalar()
                        } else {
                            text(r.joined(&["a", "é"], 3))
                        }
                    })
                    .collect();
                object([("a", Value::Array(items)), ("s", r.scalar())])
            }),
            &mut rng,
        );
    }
    for source in [
        ". = unnest!(.v.a)",
        ".x = unnest!(.v.a)",
        "x = .v\n.x = unnest!(x.a)",
        ".x = unnest!(object!(.v).a)",
        ".x = unnest!({\"a\": .v.a, \"pad\": .v.pad}.a)",
    ] {
        inputs(
            source,
            Box::new(|r| {
                let a = if r.below(4) == 0 {
                    r.value(3)
                } else {
                    r.array(2)
                };
                object([("a", a), ("pad", r.value(2))])
            }),
            &mut rng,
        );
    }
    inputs(
        ". = unnest!(.v.a.b)",
        Box::new(|r| {
            let b = if r.below(4) == 0 {
                r.value(2)
            } else {
                r.array(2)
            };
            object([("a", object([("b", b), ("pad", r.value(1))]))])
        }),
        &mut rng,
    );
    inputs(
        ".x = parse_ruby_hash!(.v)",
        Box::new(|r| text(r.document(5, "{a=>", "}"))),
        &mut rng,
    );
    for source in [
        ".x = parse_xml!(.v)",
        ".x = parse_xml!(.v, include_attr: false, trim: false)",
        ".x = parse_xml!({ .o = 1; .v }, text_key: { .n = .o; .o = 2; \"t\" }, trim: { .m = .o; .o = 3; true })",
        ".x = parse_xml!(.v, attr_prefix: \"\", always_use_text_key: true, parse_number: false)",
    ] {
        inputs(
            source,
            Box::new(|r| text(r.document(5, "<a b=\"1>\">", "</a>"))),
            &mut rng,
        );
    }
    inputs(
        r#".x = parse_groks!(.v, ["%{data::json}"])"#,
        Box::new(json_object),
        &mut rng,
    );
    inputs(
        r#".x = parse_groks!(.v, ["%{data::keyvalue}"])"#,
        Box::new(|r| pairs(r, " ")),
        &mut rng,
    );
    inputs(
        r#".x = parse_groks!(.v, ["%{data::querystring}"])"#,
        Box::new(|r| pairs(r, "&")),
        &mut rng,
    );
    inputs(
        r#".x = parse_groks!(.v, ["%{data::rubyhash}"])"#,
        Box::new(|r| text(r.document(5, "{a=>", "}"))),
        &mut rng,
    );
    inputs(
        r#".x = parse_groks!(.v, ["%{data::xml}"])"#,
        Box::new(|r| text(r.document(5, "<a b=\"1>\">", "</a>"))),
        &mut rng,
    );
    inputs(
        r#".x = parse_groks!(.v, ["%{integer} %{data::keyvalue}", "%{data:raw.line} %{data::array}", "%{data::json}"])"#,
        Box::new(|r| {
            let head = r.pick(&["7 ", "x [1,2] ", ""]);
            let tail = pairs(r, " ");
            text(format!("{head}{}", tail.to_string_lossy()))
        }),
        &mut rng,
    );
    inputs(
        ".x = parse_influxdb!(.v)",
        Box::new(line_protocol),
        &mut rng,
    );
    for source in [
        ".x = format_number!(.v.n, scale: .v.s)",
        r#".x = format_number!(.v.n, scale: .v.s, grouping_separator: ",", decimal_separator: ";")"#,
        ".x = format_number!(.v.n)",
    ] {
        inputs(
            source,
            Box::new(|r| {
                let n = match r.below(4) {
                    0 => Value::Integer(r.below(10_000_000) as i64 - 5_000_000),
                    1 => r.scalar(),
                    _ => Value::from_f64_or_zero(r.below(10_000_000) as f64 / 997.0 - 100.0),
                };
                object([("n", n), ("s", Value::Integer(r.below(40) as i64))])
            }),
            &mut rng,
        );
    }

    inputs(
        r#".x = flatten(object!(.v))"#,
        Box::new(|r| Value::Object(r.map(3))),
        &mut rng,
    );
    inputs(
        r#".x = flatten(object!(.v), "__")"#,
        Box::new(|r| Value::Object(r.map(3))),
        &mut rng,
    );
    inputs(
        r#".x = flatten(object!(.v), except: ["a", "b"])"#,
        Box::new(|r| Value::Object(r.map(3))),
        &mut rng,
    );
    inputs(
        r#".x = flatten(array!(.v))"#,
        Box::new(|r| Value::Array((0..r.below(4)).map(|_| r.value(3)).collect())),
        &mut rng,
    );
    inputs(
        r#".x = encode_logfmt(object!(.v))"#,
        Box::new(|r| Value::Object(r.map(3))),
        &mut rng,
    );
    inputs(
        r#".x = encode_key_value(object!(.v))"#,
        Box::new(|r| Value::Object(r.map(3))),
        &mut rng,
    );
    inputs(
        r#".x = encode_key_value(object!(.v), ["b", "a"])"#,
        Box::new(|r| Value::Object(r.map(3))),
        &mut rng,
    );
    inputs(
        r#".x = encode_key_value(object!(.v.o), key_value_delimiter: string!(.v.k), field_delimiter: string!(.v.f), flatten_boolean: true)"#,
        Box::new(delimited),
        &mut rng,
    );
    inputs(r#".x = parse_yaml!(.v)"#, Box::new(yaml), &mut rng);
    inputs(r#".x, .e = parse_yaml(.v)"#, Box::new(yaml), &mut rng);
    inputs(
        r#".x = sieve!(.v.a, r'[ab]')"#,
        Box::new(replacing),
        &mut rng,
    );
    inputs(
        r#".x = sieve!(.v.a, r'[ab]+', replace_single: string!(.v.p), replace_repeated: string!(.v.w))"#,
        Box::new(replacing),
        &mut rng,
    );

    for source in [
        ".x = parse_cef!(.v)",
        ".x, .e = parse_cef(.v)",
        ".x = parse_cef!(.v, strict: false, translate_custom_fields: true)",
    ] {
        inputs(source, Box::new(cef_line), &mut rng);
    }
    for source in [".x = decode_mime_q!(.v)", ".x, .e = decode_mime_q(.v)"] {
        inputs(source, Box::new(mime_words), &mut rng);
    }

    // A call with a computed argument counts the value and then parses the
    // one it counted.
    for source in [
        ".x = parse_json!(.v)",
        ".x, .e = parse_json(string!(.v))",
        ".x = parse_json!(string!(.v), max_depth: 2)",
        ".x = parse_json!(del(.v), lossy: false)",
    ] {
        inputs(source, Box::new(json_object), &mut rng);
    }
    for source in [
        ".x, .e = parse_key_value(.v)",
        ".x = parse_key_value!(string!(.v))",
        r#".x = parse_key_value!(del(.v), "=", "&", whitespace: "strict", accept_standalone_key: false)"#,
        ".x = parse_logfmt!(string!(.v))",
        ".x = parse_query_string!(string!(.v))",
        ".x = parse_csv!(string!(.v))",
        r#".x = parse_csv!(string!(.v), delimiter: "&")"#,
        ".x = parse_tokens!(string!(.v))",
        r#".x = split!(string!(.v), "&")"#,
        r#".x = split!(string!(.v), "", limit: 3)"#,
        r".x = split!(del(.v), r'[=&]')",
        ".x = split_path(string!(.v))",
        ".x = chunks!(string!(.v), 3)",
        r".x = parse_regex_all!(string!(.v), r'(?P<k>a|\')=(x)?')",
        r".x = parse_regex_all!(del(.v), r'(a)|b', numeric_groups: true)",
    ] {
        inputs(
            source,
            Box::new(|r| {
                let pairs = pairs(r, "&");
                let tail = r.joined(&[" ", "/", "'", "\"", "é", "[", ","], 5);
                text(format!("{}{tail}", pairs.to_string_lossy()))
            }),
            &mut rng,
        );
    }

    for source in [".x = parse_url!(string!(.v))", ".x = parse_url!(.v, true)"] {
        inputs(source, Box::new(url), &mut rng);
    }
    for source in [".x = parse_cbor!(.v)", ".x = parse_cbor!(string!(.v))"] {
        inputs(
            source,
            Box::new(|r| {
                let mut bytes = Vec::new();
                cbor(r, 3, &mut bytes);
                Value::Bytes(bytes.into())
            }),
            &mut rng,
        );
    }
    inputs(
        ".x = parse_aws_cloudwatch_log_subscription_message!(.v)",
        Box::new(cloudwatch),
        &mut rng,
    );
    inputs(".x = parse_syslog!(.v)", Box::new(syslog), &mut rng);
    for source in [
        ".x = to_entries!(.v)",
        ".x = tag_types_externally(.v)",
        ".x = tag_types_externally(del(.v))",
    ] {
        inputs(source, Box::new(|r| r.value(3)), &mut rng);
    }
    for source in [
        r#".x = parse_groks!(.v, ["%{data::array(json)}"])"#,
        r#".x = parse_groks!(.v, ["%{data::array(querystring)}"])"#,
    ] {
        inputs(
            source,
            Box::new(|r| {
                let parts = r.joined(&["1", "a=b", "&", ",", "[", "]", "{\"a.b\":2}", "\""], 6);
                text(format!("[{parts}]"))
            }),
            &mut rng,
        );
    }

    let mut differ = Vec::new();
    for (source, records) in programs {
        let tally = compare(source, records);
        println!(
            "{source}: {} values, {} errors, {} differ",
            tally.values,
            tally.errors,
            tally.differ()
        );
        assert!(tally.values > 0, "{source} never gave a value");
        if tally.differ() > 0 {
            differ.push(format!(
                "{source}: {}\n{}",
                tally.differ(),
                tally.first.join("\n")
            ));
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
}
