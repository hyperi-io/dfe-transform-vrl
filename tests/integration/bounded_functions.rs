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

use dfe_transform_vrl::engine::bounded::Scale;
use dfe_transform_vrl::engine::compiler::compile_vrl_at;
use dfe_transform_vrl::engine::runner::run_vrl;
use vrl::compiler::state::RuntimeState;
use vrl::compiler::{Context, TargetValue, TimeZone};
use vrl::value::{ObjectMap, Secrets, Value};

use crate::filebeat_cases as fb;
use crate::fuzz_bodies::grippo_compare::{as_stdlib, compare, is_empty, record, stdlib, swapped};
use crate::grippo_equivalence::Rng;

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

/// A value that needs `n` of what a limit counts.
type Make = fn(usize) -> Value;
/// A program, the most it takes, its value and the error one past the most.
type Limit = (&'static str, usize, Make, &'static str);

/// `source` gives `v` the stdlib's result, and one that holds something.
fn takes(source: &str, v: &Value) -> Result<(), String> {
    match as_stdlib(source, v) {
        Ok(Ok(given)) if is_empty(&given) => Err(format!("{source}: gave nothing")),
        Ok(Ok(_)) => Ok(()),
        Ok(Err(error)) => Err(format!("{source}: {error}")),
        Err(differs) => Err(format!("{source}: {differs}")),
    }
}

/// `source` fails `v` with the limit's own text, which quotes nothing from it.
fn fails(source: &str, v: Value, want: &str) -> Result<(), String> {
    match outcome(source, v) {
        Ok(_) => Err(format!("{source}: no bound")),
        Err(error) if !error.contains(want) || error.contains(MARK) => {
            Err(format!("{source}: {error}"))
        }
        Err(_) => Ok(()),
    }
}

/// Run `checks` on a Tokio worker's stack, and fail with every fault found.
fn assert_all<I>(checks: impl FnOnce() -> I + Send + 'static)
where
    I: IntoIterator<Item = Result<(), String>>,
{
    on_worker_stack(move || {
        let wrong: Vec<String> = checks().into_iter().filter_map(Result::err).collect();
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}

/// Each program takes a value at its limit as the stdlib does, and fails the next.
fn assert_limits<const N: usize>(cases: [Limit; N]) {
    assert_all(move || {
        cases.into_iter().flat_map(|(source, most, make, want)| {
            [
                takes(source, &make(most)),
                fails(source, make(most + 1), want),
            ]
        })
    });
}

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
        (
            ".x = format_number!(1.5, scale: .v)",
            Value::Integer(-1),
            "larger than",
        ),
        (
            ".x = format_number!(.v)",
            Value::from_f64_or_zero(1e100),
            "too large",
        ),
        (". = unnest!(.v.a)", nested_array(), "larger than"),
        (
            ".x = replace!(.v.a, \"a\", .v.w, count: -1)",
            object([("a", text("a".repeat(4097))), ("w", text("b".repeat(8192)))]),
            "larger than",
        ),
    ];
    assert_each_fails(cases);
}

/// Each case fails with the bound's own text, and its error quotes nothing from
/// the record.
fn assert_each_fails<const N: usize>(cases: [(&'static str, Value, &'static str); N]) {
    assert_all(move || {
        cases
            .into_iter()
            .map(|(source, v, want)| fails(source, v, want))
    });
}

/// `levels` of `open` and `close` around the marker.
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
#[expect(
    clippy::literal_string_with_formatting_args,
    reason = "grok's %{NAME:field} is not a Rust format argument"
)]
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
            r#".x = parse_groks!(.v, ["%{data:out:array(rubyhash)}"])"#,
            text(format!("[{}]", hashed(65, (16 << 20) / 65 + 1))),
            "depth times length",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(xml)}"])"#,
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
            r#".x = parse_groks!(.v, ["%{data::rubyhash}"])"#,
            text(format!("{{\"{}\"=>\"{MARK}\"}}", dotted(129))),
            "levels of nesting",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::xml}"])"#,
            text(format!("<{0}>{MARK}</{0}>", dotted(129))),
            "levels of nesting",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::rubyhash}"])"#,
            text(format!("{{\"a[100001]\"=>\"{MARK}\"}}")),
            "elements added",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::querystring}"])"#,
            text(format!("a[100001]={MARK}")),
            "elements added",
        ),
        (
            r#".x = parse_groks!(.v, ["%{a}"], aliases: {"a": "%{data::json}"})"#,
            text(format!("{{\"a[100001]\":\"{MARK}\"}}")),
            "elements added",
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
            r#".x = parse_groks!(.v, [s'%{data::keyvalue(":")}'])"#,
            text(format!("\"a[100001]\":{MARK}")),
            "elements added",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            text("{\"a[60000]\":1,\"b[60000]\":1}"),
            "elements added",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            text("{\"a[0][60000]\":1,\"a[00].b\":1,\"a[000][60000]\":1}"),
            "elements added",
        ),
        (
            r#".x = parse_groks!(.v, ["%{integer:n}", "%{data::xml}"])"#,
            text(nested("<a>", "</a>", 129)),
            "levels of nesting",
        ),
        (
            r#".x = parse_groks!(.v, ["%{integer:n}", "%{data::json}"])"#,
            text(format!("{{\"a[100001]\":\"{MARK}\"}}")),
            "elements added",
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data:out:array("[]", "\"", xml)}'])"#,
            text(format!(
                "[<b/>\"{}{MARK}{}]",
                "<a>".repeat(129),
                "</a>".repeat(129)
            )),
            "levels of nesting",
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
            r#".x = parse_groks!(.v, ["%{data:out:array(xml)}"])"#,
            text(format!("[{}]", namespaced(4097))),
            "namespaces declared",
        ),
        // A split on empty text can't be read.
        (
            r#".x = parse_groks!(.v, [s'%{data:out:array("[]", "", xml)}'])"#,
            text(format!("[{}]", namespaced(4097))),
            "namespaces declared",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(json)}"])"#,
            text(format!("[{}]", ",".repeat(VALUES - 1))),
            "values",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(querystring)}"])"#,
            text(format!("[{}]", ",".repeat(OBJECTS))),
            "objects",
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data:out:array("[]", ";", querystring)}'])"#,
            text(format!("[{}]", ";".repeat(OBJECTS))),
            "objects",
        ),
        (
            ".x = parse_influxdb!(.v)",
            text(square(317).replacen("t0=a", r"t0=a\ b", 1)),
            "field and tag pairs",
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

/// `head` and the marker filled out to `len` bytes, `tail` included.
fn filled(head: &str, len: usize, tail: &str) -> Value {
    text(format!("{}{tail}", sized(head, len - tail.len())))
}

/// A program, the longest value it takes, and a value of a given length.
const LIMITED: [(&str, usize, Make); 29] = [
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
        r#".x = parse_groks!(.v, ["%{data:out:array(keyvalue)}"])"#,
        PAIR_TEXT,
        |n| filled("[a=", n, "]"),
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
    (".x = parse_linux_authorization!(.v)", TEXT, |n| {
        filled("<13>1 2020-01-01T00:00:00Z h a 1 m - ", n, "")
    }),
    (".x = parse_logfmt!(string!(.v))", PAIR_TEXT, |n| {
        filled("a=", n, "")
    }),
    (".x = parse_query_string!(.v)", TEXT, |n| {
        filled("a=", n, "")
    }),
    (".x = parse_regex_all!(.v, r'kept')", MATCH_TEXT, |n| {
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
    ("x = .v\n.x = split!(x, \",\")", TEXT, |n| filled("", n, "")),
    ("x = .\n.x = parse_yaml!(x.v)", TREE_TEXT, |n| {
        filled("a: ", n, "")
    }),
    (".x = split!(del(.v), r',')", TEXT, |n| filled("", n, "")),
    (".x = split_path(string!(.v))", TEXT, |n| filled("", n, "")),
];

/// A limit on the length of the value one call parses, at it and one past it.
#[test]
fn each_parser_takes_a_value_at_its_length_limit_and_fails_one_past_it() {
    assert_limits(LIMITED.map(|(source, most, make)| (source, most, make, "longer than")));
}

/// The most values one JSON document holds, where an object counts as 8.
const VALUES: usize = 750_000;

/// A limit on the values one JSON document holds, at it and one past it.
#[test]
fn json_is_taken_to_its_value_limit_and_no_further() {
    assert_limits([
        (".x = parse_json!(.v)", VALUES - 2, zeros, "values"),
        ("x = .v\n.x = parse_json!(x)", VALUES - 2, zeros, "values"),
        // The string holds an escaped quote.
        (
            ".x = parse_json!(.v)",
            VALUES - 3,
            |n| text(format!(r#"["\"",{}]"#, vec!["0"; n].join(","))),
            "values",
        ),
        // A call with `max_depth` counts its document twice.
        (
            ".x = parse_json!(string!(.v), max_depth: 1)",
            VALUES / 2 - 2,
            zeros,
            "values",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            (VALUES - 11) / 9,
            |n| text(format!("{{\"a\":[{}]}}", vec!["{}"; n].join(","))),
            "values",
        ),
        // The array takes two, and each object nine with its `,`.
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(json)}"])"#,
            (VALUES - 1) / 9,
            |n| text(format!("[{}]", vec!["{}"; n].join(","))),
            "values",
        ),
    ]);
}

/// A JSON array of `n` zeros.
fn zeros(n: usize) -> Value {
    text(format!("[{}]", vec!["0"; n].join(",")))
}

const OBJECTS: usize = 93_750;

/// Keys that make ten objects each, to the limit, then one each to `objects`.
fn deep_keys(objects: usize) -> Vec<String> {
    let ten = ".a".repeat(10);
    (0..OBJECTS / 10)
        .map(|i| format!("k{i}{ten}"))
        .chain((OBJECTS..objects).map(|i| format!("z{i}.a")))
        .collect()
}

/// `count` pairs whose keys make 125 objects each.
fn deep_pairs(count: usize) -> String {
    let deep = ".a".repeat(125);
    let pairs: Vec<String> = (0..count).map(|i| format!("k{i}{deep}=0")).collect();
    pairs.join(" ")
}

#[test]
fn keys_make_objects_to_the_limit_and_no_further() {
    assert_limits([
        (
            ".x = unflatten!(.v)",
            OBJECTS,
            |n| {
                let fields = deep_keys(n).into_iter().map(|k| (k.into(), Value::from(0)));
                Value::Object(fields.collect())
            },
            "objects",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            OBJECTS,
            |n| {
                let fields: Vec<String> =
                    deep_keys(n).iter().map(|k| format!("\"{k}\":0")).collect();
                text(format!("{{{}}}", fields.join(",")))
            },
            "objects",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::querystring}"])"#,
            OBJECTS,
            |n| text(format!("{}=0", deep_keys(n).join("=0&"))),
            "objects",
        ),
    ]);
}

#[test]
fn entries_are_made_to_the_limit_and_no_further() {
    let array: Make = |n| Value::Array(vec![Value::from(0); n]);
    let map: Make = |n| {
        let fields = (0..n).map(|i| (format!("k{i}").into(), Value::from(0)));
        Value::Object(fields.collect())
    };
    let under: Make = |n| object([("a", Value::Array(vec![Value::from(0); n]))]);
    let parts: Make = |n| text(format!("[{}]", vec!["a=1"; n].join(",")));
    let cases: [(&str, Make); 12] = [
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(keyvalue)}"])"#,
            |n| text(format!("[{}]", ",".repeat(n - 1))),
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data:out:array("[]", ";", keyvalue(":"))}'])"#,
            |n| text(format!("[{}]", ";".repeat(n - 1))),
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data:a:array(querystring)} %{data:b:array(keyvalue)}'])"#,
            |n| text(format!("[{}] [{}]", ",".repeat(n - 11), ",".repeat(9))),
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data:a:keyvalue}#%{data:b:keyvalue}'])"#,
            |n| {
                // Two texts, because one is too short to reach the limit.
                let one = deep_pairs(OBJECTS / 250);
                text(format!("{one}#{one}{}", " z.a=0".repeat(n - OBJECTS)))
            },
        ),
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(querystring)}"])"#,
            parts,
        ),
        (".x = to_entries!(.v)", array),
        (".x = to_entries!(.v)", map),
        (".x = to_entries(array!(.v))", array),
        (".x = tag_types_externally(.v)", array),
        (".x = tag_types_externally(.v)", map),
        (".x = tag_types_externally(.v)", under),
        (".x = tag_types_externally(parse_json!(.v))", zeros),
    ];
    assert_limits(cases.map(|(source, make)| (source, OBJECTS, make, "objects")));
}

/// The most bytes `parse_cef` reads to find a line's keys.
const KEY_WORK: usize = 32 << 20;
/// The most names one XML document's attributes and prefixes are compared with.
const NAME_WORK: usize = 64 << 20;
/// The most levels one YAML document's flow collections take to read.
const FLOW_WORK: usize = 64 << 20;
/// The most characters one punycode label holds.
const LABEL: usize = 256;

/// The most whole numbers from 1 up that add to no more than `sum`.
const fn triangle(sum: usize) -> usize {
    ((8 * sum + 1).isqrt() - 1) / 2
}

/// An element with `count` attributes.
fn attributed(count: usize) -> String {
    let attributes: Vec<String> = (0..count).map(|i| format!(" a{i}=\"\"")).collect();
    format!("<r{}/>", attributes.concat())
}

/// `count` of `element` under 4,000 namespaces.
fn in_scope(element: &str, count: usize) -> String {
    let declared: Vec<String> = (0..4000).map(|i| format!(" xmlns:a{i}=\"u\"")).collect();
    format!("<r{}>{}</r>", declared.concat(), element.repeat(count))
}

/// The limits on work.
fn worked() -> [Limit; 15] {
    let far_back: Make = |n| Value::Integer(-i64::try_from(n).unwrap_or(i64::MAX));
    let label: Make = |n| text("\u{e9}".repeat(n));
    [
        (
            ".x = parse_cef!(.v)",
            // Less what `CEF_HEAD` takes on its own.
            triangle(KEY_WORK - 53),
            |n| text(format!("{CEF_HEAD}{}", " ".repeat(n))),
            "for its length",
        ),
        (
            ".x = parse_xml!(.v)",
            NAME_WORK.isqrt(),
            |n| text(attributed(n)),
            "too many attributes",
        ),
        (
            ".x = parse_xml!(.v)",
            // The root takes one for its name, and each element two.
            (NAME_WORK - 2 * 4000 * 4000 - 4000) / 8000,
            |n| text(in_scope("<a0:b/>", n)),
            "too many attributes",
        ),
        (
            ".x = parse_xml!(.v)",
            (NAME_WORK - 2 * 4000 * 4000 - 4000) / 4000,
            |n| text(in_scope("<b/>", n)),
            "too many attributes",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(xml)}"])"#,
            (NAME_WORK / 6).isqrt(),
            |n| text(format!("[{}]", vec![attributed(n); 6].join(","))),
            "too many attributes",
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data:out:array("[]", "\"", xml)}'])"#,
            NAME_WORK.isqrt(),
            |n| text(format!("[{}]", attributed(n).replace('"', "'"))),
            "too many attributes",
        ),
        (".x = encode_punycode!(.v)", LABEL, label, "a label over"),
        (
            ".x = encode_punycode!(.v, validate: false)",
            LABEL,
            label,
            "a label over",
        ),
        (
            ".x = decode_punycode!(.v, validate: false)",
            LABEL,
            |n| text(format!("a.xn--{}", "a".repeat(n - 4))),
            "a label over",
        ),
        (".x = set!([], [.v], 1)", 10_000, far_back, "too far ahead"),
        (
            ".x = set!(.v, [-100500], 1)",
            99_999,
            // One element fewer in the array is one more ahead of it.
            |n| Value::Array(vec![Value::Integer(1); 200_001 - n]),
            "too far ahead",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            10_000,
            |n| text(format!("{{\"a[-{n}]\":1}}")),
            "too far ahead",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::keyvalue}"])"#,
            10_000,
            |n| text(format!("\"a[-{n}]\"=1")),
            "too far ahead",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::rubyhash}"])"#,
            10_000,
            |n| text(format!("{{\"a[-{n}]\"=>1}}")),
            "too far ahead",
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::querystring}"])"#,
            10_000,
            |n| text(format!("a[-{n}]=1")),
            "too far ahead",
        ),
    ]
}

/// Each limit on work, at it and one past it.
#[test]
fn each_call_works_to_its_limit_and_no_further() {
    assert_limits(worked());

    // The parser takes 128 levels, so at the limit the error is its own.
    let source = ".x = parse_yaml!(.v)";
    let most = triangle(FLOW_WORK);
    let own = as_stdlib(source, &text("[".repeat(most)))
        .expect("the stdlib's error")
        .expect_err("no document is this deep");
    assert!(own.contains("recursion limit"), "{own}");
    fails(source, text("[".repeat(most + 1)), "for its length").expect("the limit's error");
}

/// A closer that YAML reads as text leaves its collection open.
#[test]
fn a_yaml_closer_in_a_scalar_a_comment_or_a_tag_closes_nothing() {
    // A `[` and a `,` at each level.
    let twice = FLOW_WORK.isqrt() - 1;
    let cases = [
        ("", "[\"]\",", twice),
        ("", "[\"\\\"]\",", twice),
        ("", "[']',", twice),
        ("", "[''']',", twice),
        ("", "[!<]> a,", twice),
        ("", "[a:\u{85}\"]\",", triangle(FLOW_WORK / 3)),
        ("", "[#]\n", triangle(FLOW_WORK)),
        // The head opens one more.
        ("[it's,", "[\"]\",", twice - 1),
        // After block text the closer is a mark as well.
        ("a: it's\nb: ", "[\"]\",", triangle(FLOW_WORK / 3)),
    ];
    assert_all(move || {
        cases.into_iter().flat_map(|(head, level, most)| {
            let source = ".x = parse_yaml!(.v)";
            let deep = |levels| text(format!("{head}{}", level.repeat(levels)));
            let at_most = match as_stdlib(source, &deep(most)) {
                Ok(Err(_)) => Ok(()),
                other => Err(format!("{level:?} at the limit: {other:?}")),
            };
            let past = fails(source, deep(most + 1), "for its length");
            [at_most, past.map_err(|e| format!("{level:?}: {e}"))]
        })
    });
}

/// `vrl.limit_scale` multiplies a limit there for memory and no other.
#[test]
fn a_scale_moves_the_memory_limits_alone() {
    let at = |source: &str, scale: u8, v: Value| {
        let program = compile_vrl_at(source, None, Scale::new(scale))
            .unwrap_or_else(|e| panic!("compile of {source}: {e}"))
            .program;
        run_vrl(&program, &mut record(v))
            .map(|_| ())
            .map_err(|e| e.to_string())
    };
    // A program, the most it takes at a scale of 1, and a value of a given count.
    let moves: [(&str, usize, Make); 4] = [
        (".x = join!([.v, .v])", BYTES / 2, |n| text("b".repeat(n))),
        (".x = to_entries!(.v)", OBJECTS, |n| {
            Value::Array(vec![Value::from(0); n])
        }),
        (".x = set!([], [.v], 1)", 100_000, |n| {
            Value::Integer(n as i64)
        }),
        // The document and its array take two.
        (".x = parse_json!(.v)", VALUES, |n| zeros(n - 2)),
    ];
    let stays = [
        (".x = set!({}, .v, 1)", Value::Array(vec![text("a"); 129])),
        (
            ".x = unflatten!(.v)",
            object([(&dotted(129), Value::from(1))]),
        ),
        (".x = parse_xml!(.v)", text(nested("<a>", "</a>", 129))),
        (".x = parse_ruby_hash!(.v)", text(nested("{a=>", "}", 129))),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            text(format!("{{\"{}\":1}}", dotted(129))),
        ),
        (
            ".x = parse_ruby_hash!(.v)",
            text(hashed(65, (16 << 20) / 65 + 1)),
        ),
        (
            ".x = parse_yaml!(.v)",
            text("[".repeat(triangle(FLOW_WORK) + 1)),
        ),
        (".x = parse_influxdb!(.v)", text(square(317))),
        (".x = parse_xml!(.v)", text(namespaced(4097))),
    ];
    on_worker_stack(move || {
        // `parse_yaml` and the two shorter lengths are limits on time.
        let (longer, same): (Vec<_>, Vec<_>) = LIMITED
            .into_iter()
            .partition(|(source, most, _)| *most >= TREE_TEXT && !source.contains("parse_yaml"));
        for (source, most, make) in moves.into_iter().chain(longer) {
            let past = make(most + 1);
            assert!(at(source, 1, past.clone()).is_err(), "{source} at 1");
            assert_eq!(at(source, 2, past), Ok(()), "{source} at 2");
            let twice = at(source, 2, make(2 * most + 1));
            assert!(twice.is_err(), "{source} past twice the limit");
        }
        let same = same
            .into_iter()
            .map(|(source, most, make)| (source, make(most + 1)));
        let work = worked().map(|(source, most, make, _)| (source, make(most + 1)));
        for (source, v) in stays.into_iter().chain(same).chain(work) {
            let one = at(source, 1, v.clone());
            assert!(one.is_err(), "{source} at 1");
            assert_eq!(at(source, 16, v), one, "{source} at 16");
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

    // vrl takes `??` only on a call that can fail by its own types.
    let compiles = |source| compile_vrl_at(source, None, Scale::default()).is_ok();
    assert!(compiles(r#".x = split(.v, ",") ?? []"#));
    assert!(!compiles(r#".x = split(string!(.v), ",") ?? []"#));
}

/// Past the count of element starts, the parser's own depth decides, and each
/// `keyvalue` key is counted apart.
#[test]
fn each_call_takes_a_record_its_count_alone_would_fail() {
    let shallow = format!("{}<b/><b/>{}", "<a>".repeat(127), "</a>".repeat(127));
    let wide = format!("<r>{}</r>", "<a>1</a>".repeat(200));
    let shared = (0..=OBJECTS)
        .map(|i| (format!("p.q.r.k{i}").into(), Value::from(0)))
        .collect();
    let no_tags = line("a", 1000).replacen(",t=a", "", 1);
    let wide_line = line("a", 3000).replacen(",t=a", "", 1);
    let commented = format!("# {}\n{}", "a=b ".repeat(700), line("a", 1));
    let escaped: Vec<String> = (0..700).map(|i| format!("f\\ {i}=1")).collect();
    let addresses: Vec<String> = (0..60).map(|i| format!("k{i}=10.0.0.1")).collect();
    let quoted: Vec<String> = (0..60).map(|i| format!("\"k{i}\"=\"v{i}\"")).collect();
    let elements: Vec<String> = (0..500).map(|i| format!("\"k[{i}]\":0")).collect();
    let siblings: Vec<String> = (0..40_000).map(|i| format!("\"p.q.r.k{i}\":0")).collect();
    let block = format!("{}\n", "a".repeat(1023));
    let event = format!("<e id='1' at='2'>{}</e>", "x".repeat(500));
    let replaced = object([
        ("a", text(block.repeat(24 << 10))),
        ("p", text("a".repeat(1023))),
        ("w", text("b".repeat(1023))),
    ]);
    let raw = object([
        ("a", Value::Array(vec![Value::Integer(1); 512])),
        ("pad", Value::Bytes(vec![0xff; 40 << 10].into())),
    ]);
    let few = object([("a", text("a".repeat(4097))), ("w", text("b".repeat(8192)))]);
    let cases = [
        // Marks inside a string count as neither values nor nesting.
        (
            ".x = parse_json!(.v)",
            text(format!(r#"{{"m":"\"\\{}"}}"#, ",".repeat(VALUES + 1))),
        ),
        (
            ".x = parse_ruby_hash!(.v)",
            text(format!(r#"{{"m"=>"\"{}"}}"#, "[".repeat(200))),
        ),
        (".x = replace!(.v.a, \"a\", .v.w, count: 1)", few.clone()),
        (".x = replace!(.v.a, r'a', .v.w, count: 1)", few.clone()),
        (".x = replace!(.v.a, \"a\", .v.w, count: 0)", few),
        (
            r#".x = parse_groks!(.v, [s'%{data::keyvalue("=", "", "", ",")}'])"#,
            text(addresses.join(",")),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::keyvalue}"])"#,
            text(quoted.join(",")),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::keyvalue}"])"#,
            text("took [60000] of [60000] a=1"),
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data::keyvalue(":", "/", "<>")}'])"#,
            text("took [60000] of [60000] a:<b c>"),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            text(format!("{{{}}}", elements.join(","))),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            text(format!("{{{}}}", siblings.join(","))),
        ),
        // A mark in a value makes no object, in its own text or the next one.
        (
            r#".x = parse_groks!(.v, [s'%{data:a:keyvalue}#%{data:b:keyvalue}'])"#,
            text(format!(
                "{}#{}",
                vec![format!("k=a{}", ".a".repeat(100)); 600].join(" "),
                deep_pairs(320)
            )),
        ),
        // A filter's length limit is on the text it's given.
        (
            r#".x = parse_groks!(.v, ["%{integer} %{data::keyvalue}", "%{data:m}"])"#,
            filled("", PAIR_TEXT + 1, ""),
        ),
        (
            r#".x = parse_groks!(.v, ["%{integer} %{data::rubyhash}", "%{data:m}"])"#,
            filled("", TREE_TEXT + 1, ""),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(rubyhash)}"])"#,
            text(format!("[{}]", vec!["{a=>1}"; 200].join(","))),
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data:out:array("()", ";", rubyhash)}'])"#,
            text(format!("({})", vec!["{a=>1}"; 200].join(";"))),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(xml)}"])"#,
            text(format!("[{}]", vec!["<a>1</a>"; 200].join(","))),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(xml)}"])"#,
            text(format!("[{}]", vec![event.clone(); 100].join(","))),
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data:out:array("[]", "\"", xml)}'])"#,
            text(format!("[{}]", vec![event; 100].join("\""))),
        ),
        // Each document declares its own namespaces.
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(xml)}"])"#,
            text(format!("[{}]", vec![namespaced(3000); 2].join(","))),
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data:out:array("[]", "\"", xml)}'])"#,
            text(format!("[{}]", vec!["<a>1</a>"; 200].join("\""))),
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data:out:array("[]", "\"", rubyhash)}'])"#,
            text(format!("[{}]", vec!["{a=>1}"; 200].join("\""))),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(json)}"])"#,
            text(format!("[{}]", vec!["{}"; 200].join(","))),
        ),
        (
            ".x = parse_yaml!(.v)",
            text(format!("[{}]", "[],".repeat(80_000))),
        ),
        (
            ".x = parse_yaml!(.v)",
            text(format!("a: [{}]", "[],".repeat(80_000))),
        ),
        (
            ".x = parse_yaml!(.v)",
            text(format!("[{}]", "{\"a\": \"]\"},".repeat(20_000))),
        ),
        (".x = parse_yaml!(.v)", text("a: 'R&D, 2 * 3'")),
        (
            ".x = encode_punycode!(.v, validate: false)",
            text("a".repeat(5_000)),
        ),
        (
            ".x = encode_punycode!(.v, validate: false)",
            text("b\u{fc}cher.example.".repeat(1_000)),
        ),
        (
            ".x = parse_cef!(.v)",
            text(format!("{CEF_HEAD}{}", "word ".repeat(200_000))),
        ),
        (".x = replace!(.v.a, .v.p, .v.w)", replaced.clone()),
        (".x = replace!(.v.a, r'a+', .v.w)", replaced),
        (". = unnest!(.v.a)", raw),
        (".x = parse_influxdb!(.v)", text(wide_line)),
        (".x = parse_influxdb!(.v)", text(commented)),
        (
            ".x = parse_influxdb!(.v)",
            text(format!("m,t=a {}", escaped.join(","))),
        ),
        (".x = unflatten!(.v)", Value::Object(shared)),
        (".x = parse_xml!(.v)", text(shallow)),
        (".x = parse_xml!(.v)", text(wide.clone())),
        (r#".x = parse_groks!(.v, ["%{data::xml}"])"#, text(wide)),
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(querystring)}"])"#,
            text(format!("[q={}]", "word ".repeat(OBJECTS))),
        ),
        (
            r#".x = parse_groks!(.v, [s'%{data:out:array("[]", ";", querystring)}'])"#,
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
    assert_all(move || cases.into_iter().map(|(source, v)| takes(source, &v)));
}

#[test]
fn each_bounded_function_takes_a_record_at_its_bound() {
    let cases: [(&str, Value); 21] = [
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
            r#".x = parse_groks!(.v, ["%{data::rubyhash}"])"#,
            text(format!("{{\"{}\"=>1}}", dotted(128))),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::xml}"])"#,
            text(format!("<{0}>1</{0}>", dotted(128))),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::querystring}"])"#,
            text(format!("{}=1", dotted(128))),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::rubyhash}"])"#,
            text("{\"a[100000]\"=>1}"),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::querystring}"])"#,
            text("a[100000]=1"),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(xml)}"])"#,
            text(format!("[{}]", namespaced(4096))),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            text("{\"a[100000]\":1}"),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data:out:array(rubyhash)}"])"#,
            text(format!("[{}1{}]", "{a=>".repeat(128), "}".repeat(128))),
        ),
        (
            r#".x = parse_groks!(.v, ["%{data::json}"])"#,
            text("{\"a[60000]\":1,\"a[100000]\":1}"),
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
    assert_all(move || cases.into_iter().map(|(source, v)| takes(source, &v)));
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
    assert_each_fails(cases);
}

/// An event that each of `a`'s `count` elements gets a copy of.
fn padded_array(count: usize) -> Value {
    object([
        ("a", Value::Array(vec![Value::Integer(1); count])),
        ("pad", text("b".repeat(64 * 1024))),
    ])
}

/// An event past the byte bound once copied, its bytes objects of one key.
fn nested_array() -> Value {
    object([
        ("a", Value::Array(vec![Value::Integer(1); 512])),
        (
            "o",
            Value::Array(vec![object([("k", Value::Integer(1))]); 100]),
        ),
    ])
}

/// A result of the most bytes one call builds is given, and one byte more fails.
#[test]
fn a_result_is_built_to_the_byte_bound_and_no_further() {
    let sized: Make = |n| text("b".repeat(n));
    // 1,000 matches in a value `n` bytes longer than them.
    let few: Make = |n| text("b".repeat(1000) + &"a".repeat(n));
    let cases: [(&str, usize, Make); 19] = [
        (
            r#".x = redact(string!(.v), filters: [r'b'], redactor: {"type": "text", "replacement": "cc"})"#,
            BYTES - 2000,
            few,
        ),
        // The second filter doubles what the first wrote.
        (
            r#".x = redact(string!(.v), filters: [r'b', r'c'], redactor: {"type": "text", "replacement": "cc"})"#,
            BYTES - 4000,
            few,
        ),
        (
            r#".x = redact(string!(.v), filters: [{"type": "pattern", "patterns": ["b"]}], redactor: {"type": "text", "replacement": "cc"})"#,
            BYTES - 2000,
            few,
        ),
        // Every string in the value counts.
        (
            r#".x = redact!(.v, filters: [r'b'], redactor: {"type": "text", "replacement": "cc"})"#,
            (BYTES - 4000) / 2,
            |n| {
                let one = text("b".repeat(1000) + &"a".repeat(n));
                object([("a", one.clone()), ("b", Value::Array(vec![one]))])
            },
        ),
        (
            r#".x = redact(string!(.v), filters: [r'b'], redactor: {"type": "sha2", "variant": "SHA-512", "encoding": "base16"})"#,
            BYTES - 128_000,
            few,
        ),
        (
            r#".x = redact(string!(.v), filters: [r'b'], redactor: "sha3")"#,
            BYTES - 88_000,
            few,
        ),
        // Each number and its space become 45 bytes.
        (
            r#".x = redact(string!(.v), filters: ["us_social_security_number"], redactor: "sha2")"#,
            BYTES - 45_000,
            |n| text("123-12-1234 ".repeat(1000) + &"a".repeat(n)),
        ),
        // Each broken byte becomes three.
        (".x = redact!(.v, filters: [])", BYTES / 3, |n| {
            Value::Bytes(vec![0xff; n].into())
        }),
        (".x = join!([.v, .v])", BYTES / 2, sized),
        // The quotes take two bytes.
        (".x = encode_json(.v)", BYTES - 2, sized),
        (".x = encode_json(.v, pretty: false)", BYTES - 2, sized),
        // The braces, the key, the indent and two line breaks take 13 bytes.
        (
            ".x = encode_json({\"a\": .v}, pretty: true)",
            BYTES - 13,
            sized,
        ),
        // Each `0` is on a line of its own, indented 128 spaces, and the 64
        // arrays around them take 8,318 bytes.
        (
            ".x = encode_json(.v, pretty: true)",
            (BYTES - 8318) / 131,
            |n| {
                let zeros = Value::Array(vec![Value::from(0); n]);
                (1..64).fold(zeros, |under, _| Value::Array(vec![under]))
            },
        ),
        (".x = format_number!(1.5, scale: .v)", BYTES - 2, |n| {
            Value::Integer(n as i64)
        }),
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
        (
            ".x = sieve!(.v.a, r'a', replace_single: string!(.v.w))",
            BYTES / 8192,
            |n| object([("a", text("ab".repeat(n))), ("w", text("b".repeat(8192)))]),
        ),
        (
            ".x = sieve!(.v.a, r'a', replace_repeated: string!(.v.w))",
            BYTES / 8192,
            |n| object([("a", text("abb".repeat(n))), ("w", text("b".repeat(8192)))]),
        ),
        (
            ".x = replace_with!(string!(.v.a), r'a') -> |m| { string!(.v.w) }",
            BYTES / 8192,
            |n| object([("a", text("a".repeat(n))), ("w", text("b".repeat(8192)))]),
        ),
    ];
    assert_limits(cases.map(|(source, most, make)| (source, most, make, "larger than")));
}

/// `count` values under one long key.
fn under_a_long_key(count: usize) -> Value {
    let leaves: ObjectMap = (0..count)
        .map(|i| (i.to_string().into(), text(MARK)))
        .collect();
    object([(&"k".repeat(4096), Value::Object(leaves))])
}

/// The same, in an array.
fn array_under_a_long_key(count: usize) -> Value {
    object([(&"k".repeat(4096), Value::Array(vec![Value::from(0); count]))])
}

/// `count` pairs, and a delimiter of 8 KiB.
fn delimited_pairs(count: usize) -> Value {
    let pairs = (0..count).map(|i| (i.to_string().into(), Value::from(0)));
    object([
        ("o", Value::Object(pairs.collect())),
        ("d", text("d".repeat(8192))),
    ])
}

/// A YAML document that repeats a long text `count` times.
fn aliased(count: usize) -> Value {
    let aliases = vec!["*a"; count].join(",");
    text(format!(
        "a: &a \"{MARK}{}\"\nb: [{aliases}]",
        "x".repeat(64 * 1024)
    ))
}

/// The same, in its keys.
fn aliased_keys(count: usize) -> Value {
    let maps = vec!["{*a : 1}"; count].join(",");
    text(format!("a: &a 1.{}\nb: [{maps}]", "0".repeat(64 * 1024)))
}

/// `count` of `element`, and a name of 8 KiB for each.
fn named_elements(element: &str, count: usize) -> Value {
    object([
        ("a", text(format!("<r>{}</r>", element.repeat(count)))),
        ("w", text("k".repeat(8192))),
    ])
}

/// A result a little under the byte bound is the stdlib's, and one past it fails.
#[test]
fn each_function_that_copies_takes_an_event_to_the_byte_bound_and_no_further() {
    let cases: [(&str, usize, usize, Make); 21] = [
        (
            ".x = parse_xml!(.v.a, text_key: string!(.v.w), always_use_text_key: true)",
            2000,
            2048,
            |n| named_elements("<a>1</a>", n),
        ),
        (
            ".x = parse_xml!(.v.a, attr_prefix: string!(.v.w))",
            2000,
            2048,
            |n| named_elements("<a b=\"1\"/>", n),
        ),
        (
            ".x = replace!(.v, r'.+', \"$0$0$0$0$0$0$0$0$0$0\")",
            BYTES / 10 - 2,
            BYTES / 10 + 1,
            |n| text("a".repeat(n)),
        ),
        (
            ".x = format_number!(1.5, decimal_separator: .v)",
            BYTES / 3 - 1,
            BYTES / 3 + 1,
            |n| Value::Bytes(vec![0xff; n].into()),
        ),
        (
            ".x = format_number!(1234.5, grouping_separator: .v, decimal_separator: .v)",
            BYTES / 2 - 8,
            BYTES / 2,
            |n| text("b".repeat(n)),
        ),
        (
            ".x = encode_logfmt(object!(.v))",
            BYTES / 2 - 64,
            BYTES / 2,
            |n| object([("a", text("\"".repeat(n)))]),
        ),
        (
            ".x = encode_key_value(object!(.v))",
            BYTES / 3 - 64,
            BYTES / 3,
            |n| object([("a", text("\n".repeat(n)))]),
        ),
        (".x = flatten(object!(.v))", 8000, 8192, under_a_long_key),
        // It copies the array with the event.
        (". = unnest!(.v.a)", 450, 512, padded_array),
        ("x = .v\n. = unnest!(x.a)", 500, 512, padded_array),
        (". = unnest!(object!(.v).a)", 500, 512, padded_array),
        (
            ". = unnest!({\"a\": .v.a, \"pad\": .v.pad}.a)",
            500,
            512,
            padded_array,
        ),
        (
            ".x = encode_logfmt(object!(.v))",
            8000,
            8192,
            under_a_long_key,
        ),
        (
            ".x = encode_key_value(object!(.v))",
            8000,
            8192,
            under_a_long_key,
        ),
        (
            ".x = encode_logfmt(object!(.v))",
            8000,
            8192,
            array_under_a_long_key,
        ),
        (
            ".x = encode_key_value(object!(.v))",
            8000,
            8192,
            array_under_a_long_key,
        ),
        (
            ".x = encode_key_value(object!(.v.o), key_value_delimiter: string!(.v.d))",
            4000,
            4096,
            delimited_pairs,
        ),
        (
            ".x = encode_key_value(object!(.v.o), field_delimiter: string!(.v.d))",
            4000,
            4096,
            delimited_pairs,
        ),
        (".x = parse_yaml!(.v)", 500, 512, aliased),
        (".y = parse_yaml!(.v)", 500, 512, aliased_keys),
        (".x = parse_influxdb!(.v)", 500, 512, |n| {
            text(line(&"b".repeat(65_536), n))
        }),
    ];
    assert_all(move || {
        cases.into_iter().flat_map(|(source, under, past, make)| {
            [
                takes(source, &make(under)),
                fails(source, make(past), "larger than"),
            ]
        })
    });
}

/// A call whose argument is computed runs vrl's function in the program's zone.
#[test]
fn a_computed_argument_keeps_the_program_time_zone() {
    let source = ".x = parse_syslog!(string!(.v))";
    let line = record(text("<34>Oct 11 2020 22:14:15 h su: x"));
    let [want, got] = [stdlib(source), swapped(source)].map(|program| {
        let mut target = TargetValue {
            value: line.clone(),
            metadata: Value::Object(ObjectMap::new()),
            secrets: Secrets::default(),
        };
        let mut state = RuntimeState::default();
        // A test host is unlikely to be in this zone.
        let zone = TimeZone::Named(chrono_tz::Pacific::Chatham);
        program
            .resolve(&mut Context::new(&mut target, &mut state, &zone))
            .map_err(|e| e.to_string())
    });
    assert!(want.is_ok(), "{want:?}");
    assert_eq!(got, want);
}

/// vrl's own error comes through where a call is within every limit.
#[test]
fn an_error_vrl_gives_is_given_word_for_word() {
    for (source, want) in [
        (
            ".x = replace_with!(string!(.v), r'(?P<string>a)') -> |_m| { \"b\" }",
            "cannot be named",
        ),
        (
            ".x = replace_with!(string!(.v), r'(?P<captures>a)') -> |_m| { \"b\" }",
            "cannot be named",
        ),
        (".x = flatten!(.v)", "expected"),
    ] {
        let given = as_stdlib(source, &text("a")).expect("the stdlib's result");
        let error = given.expect_err(source);
        assert!(error.contains(want), "{error}");
    }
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

impl Rng {
    fn pick(&mut self, parts: &[&str]) -> String {
        parts[self.below(parts.len())].to_owned()
    }

    fn scalar(&mut self) -> Value {
        match self.below(6) {
            0 => Value::Null,
            1 => Value::Boolean(self.below(2) == 0),
            2 => Value::Integer(self.below(20) as i64 - 5),
            3 => Value::from_f64_or_zero(self.below(2000) as f64 / 8.0 - 50.0),
            _ => text(self.text(&["a", "b", ".", "_", "1", "é", " "], 6)),
        }
    }

    fn array(&mut self, depth: usize) -> Value {
        Value::Array((0..self.below(4)).map(|_| self.value(depth)).collect())
    }

    fn map(&mut self, depth: usize) -> ObjectMap {
        (0..self.below(5))
            .map(|_| {
                let key = self.text(&["a", "b", ".", ".", "_"], 5);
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
            doc.push_str(&self.text(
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
    text(r.text(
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
        ("a", text(r.text(&["a", "b", "1", "é", "."], 12))),
        ("p", text(r.text(&["$", "x", "é"], 3))),
        ("w", text(r.text(&["y", "é"], 4))),
    ])
}

/// Keys that read as paths, plain ones and ones that don't parse.
const KEYS: [&str; 8] = ["a", "b", ".", ".", "_", "[1]", "[-2]", "["];

fn json_object(r: &mut Rng) -> Value {
    let mut map = r.map(2);
    for _ in 0..r.below(3) {
        map.insert(r.text(&KEYS, 4).into(), r.value(2));
    }
    text(serde_json::to_string(&Value::Object(map)).unwrap_or_default())
}

/// Pairs in the form `keyvalue` and `querystring` read, `between` them.
fn pairs(r: &mut Rng, between: &str) -> Value {
    let pairs: Vec<String> = (0..r.below(4))
        .map(|_| {
            let key = r.text(&["a", "b", ".", "[1]", "[", "\"", " "], 4);
            format!("{key}={}", r.text(&["x", "1", ".", "[2]", "\""], 3))
        })
        .collect();
    text(pairs.join(between))
}

fn line_protocol(r: &mut Rng) -> Value {
    let lines: Vec<String> = (0..=r.below(3))
        .map(|_| {
            let head = r.pick(&["m", "m,t=1", "m,t=a\\ b,u=2", "# m", ""]);
            let field = r.pick(&["f=1", "g=2i", "h=true", "s=\"x\ny\"", "k=", "f"]);
            let more = r.text(&[",i=3", ",j=4u", " 1590488773254420000", " "], 2);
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
    text(format!("{head}{}", r.text(&parts, 6)))
}

fn mime_words(r: &mut Rng) -> Value {
    let parts = [
        "=?", "?=", "?", "utf-8", "bogus", "Q", "B", "a", "=41", "_", " ",
    ];
    text(r.text(&parts, 8))
}

fn url(r: &mut Rng) -> Value {
    let scheme = r.pick(&["http", "https", "ftp", "x", ""]);
    let host = r.pick(&["h", "u:p@h.example", "10.0.0.1", "[::1]", ""]);
    let port = r.pick(&["", ":80", ":8443", ":x"]);
    let path = r.text(&["/", "a", "?", "k=v", "&", "#f", "%20", "é"], 6);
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
        r.text(&["a", " ", "é", ":", "["], 5)
    ))
}

const RECORDS: usize = 4_000;

/// Each form of filter and redactor `redact` takes.
const REDACTIONS: [&str; 7] = [
    r".x = redact!(.v, filters: [r'a|b', r'[0-9]+'])",
    r#".x = redact!(.v, filters: [{"type": "pattern", "patterns": ["a", "", r'b*', "\"", "{", "\\"]}], redactor: {"type": "text", "replacement": "{\\}\"\n$0é"})"#,
    r#".x = redact!(.v, filters: ["us_social_security_number", r'\'|\\'], redactor: "sha2")"#,
    r#".x = redact!(.v, filters: [{"type": "us_social_security_number"}, r'\.'], redactor: {"type": "sha3", "variant": "SHA3-224", "encoding": "hex"})"#,
    r#".x = redact!(.v, filters: [r'[aé]'], redactor: {"type": "sha2"})"#,
    r".x = redact!(.v, filters: [])",
    r#".x, .e = redact(del(.v), filters: [r'\s'], redactor: "full")
[.x, .e]"#,
];

/// Text, broken UTF-8 and containers with things to redact in them.
fn redactable(r: &mut Rng) -> Value {
    const PARTS: [&str; 15] = [
        "a",
        "b",
        "1",
        "-",
        " ",
        "é",
        "\"",
        "'",
        "\\",
        "{",
        "}",
        "\n",
        ".",
        "$",
        "123-12-1234",
    ];
    match r.below(5) {
        0 => r.value(3),
        1 => {
            let broken = vec![0xff; r.below(3)];
            Value::Bytes([broken, r.text(&PARTS, 8).into_bytes()].concat().into())
        }
        2 => {
            let listed = Value::Array(vec![text(r.text(&PARTS, 6)), r.scalar()]);
            object([("m", text(r.text(&PARTS, 12))), ("n", listed)])
        }
        _ => text(r.text(&PARTS, 12)),
    }
}

#[test]
fn redact_gives_the_stdlib_result_over_the_filebeat_lines() {
    let lines = fb::cases().iter().map(|case| text(case.line.clone()));
    for source in REDACTIONS {
        let tally = compare(source, lines.clone());
        assert!(tally.filled > 0, "{source} never gave a value");
        assert_eq!(tally.differ(), 0, "{source}: {}", tally.first.join("\n"));
    }
}

#[test]
#[expect(
    clippy::literal_string_with_formatting_args,
    reason = "grok's %{NAME:field} is not a Rust format argument"
)]
fn below_the_bounds_each_function_gives_the_stdlib_result() {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let mut differ = Vec::new();
    let mut inputs = |source, mut make: Box<dyn FnMut(&mut Rng) -> Value>, rng: &mut Rng| {
        let tally = compare(source, (0..RECORDS).map(|_| make(rng)));
        println!(
            "{source}: {} values, {} errors, {} differ",
            tally.values,
            tally.errors,
            tally.differ()
        );
        assert!(tally.filled > 0, "{source} never gave a value");
        if tally.differ() > 0 {
            differ.push(format!(
                "{source}: {}\n{}",
                tally.differ(),
                tally.first.join("\n")
            ));
        }
    };

    for source in REDACTIONS {
        inputs(source, Box::new(redactable), &mut rng);
    }

    // At least one array: the empty case has its own test.
    for source in [
        ".x = zip!(.v)",
        ".x, .e = zip(.v)\n[.x, .e]",
        ".x = zip!(array!(.v))",
    ] {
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
        ".x, .e = set(.v.value, .v.path, .v.data)\n[.x, .e]",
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
        r#".x = replace_with!(string!(.v.a), r'(a|b)(?P<n>1)?', count: .v.c) -> |m| { (string(m.n) ?? "-") + string!(m.captures[0]) + m.string }"#,
        r".x = replace_with!(string!(.v.a), r'(b)?1') -> |m| { .last = m; string!(.v.w) }",
        ".x, .e = replace_with(string!(.v.a), r'a', count: .v.c) -> |_m| { string!(.v.w) }\n[.x, .e]",
        ".x = encode_punycode!(.v.a)",
        ".x = encode_punycode!(string!(.v.a), validate: false)",
        ".x = decode_punycode!(\"xn--caf-dma.\" + string!(.v.p))",
        ".x = decode_punycode!(.v.a, validate: false)",
    ] {
        inputs(
            source,
            Box::new(|r| {
                object([
                    ("a", text(r.text(&["a", "b", "1", "é", "."], 12))),
                    ("p", text(r.text(&["a", "b", "1"], 2))),
                    (
                        "w",
                        text(r.text(&["$", "1", "0", "n", "{", "}", "x", "é"], 6)),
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
                            text(r.text(&["a", "é"], 3))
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
    inputs(
        ".x, .e = parse_yaml(.v)\n[.x, .e]",
        Box::new(yaml),
        &mut rng,
    );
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
        ".x, .e = parse_cef(.v)\n[.x, .e]",
        ".x = parse_cef!(.v, strict: false, translate_custom_fields: true)",
    ] {
        inputs(source, Box::new(cef_line), &mut rng);
    }
    for source in [
        ".x = decode_mime_q!(.v)",
        ".x, .e = decode_mime_q(.v)\n[.x, .e]",
    ] {
        inputs(source, Box::new(mime_words), &mut rng);
    }

    // A call with a computed argument counts the value and then parses the
    // one it counted.
    for source in [
        ".x = parse_json!(.v)",
        ".x, .e = parse_json(string!(.v))\n[.x, .e]",
        ".x = parse_json!(string!(.v), max_depth: 2)",
        ".x = parse_json!(del(.v), lossy: false)",
    ] {
        inputs(source, Box::new(json_object), &mut rng);
    }
    for source in [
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
                let tail = r.text(&[" ", "/", "'", "\"", "é", "[", ","], 5);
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
        ".x = encode_json(.v)",
        ".x = encode_json(.v, pretty: false)",
        ".x = encode_json(.v, pretty: true)",
        ".x = encode_json({ .o = 1; .v }, pretty: { .n = .o; .o = 2; true })",
        ".x = to_entries!(.v)",
        ".x = tag_types_externally(.v)",
        ".x = tag_types_externally(del(.v))",
    ] {
        inputs(source, Box::new(|r| r.value(3)), &mut rng);
    }
    for source in [
        r#".x = parse_groks!(.v, ["%{data:out:array(json)}"])"#,
        r#".x = parse_groks!(.v, ["%{data:out:array(querystring)}"])"#,
    ] {
        inputs(
            source,
            Box::new(|r| {
                let parts = r.text(&["1", "a=b", "&", ",", "[", "]", "{\"a.b\":2}", "\""], 6);
                text(format!("[{parts}]"))
            }),
            &mut rng,
        );
    }

    assert!(differ.is_empty(), "{}", differ.join("\n"));
}
