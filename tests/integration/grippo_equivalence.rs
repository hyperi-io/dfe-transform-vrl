// Project:   dfe-transform-vrl
// File:      tests/integration/grippo_equivalence.rs
// Purpose:   Each grippo-backed vrl function against the vrl stdlib it replaces
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each function `engine::grippo` swaps, run beside the vrl stdlib's own on
//! the same program and record. The stdlib's result is the reference, its
//! error text included: dfe-transform-vector runs the same functions inside
//! Vector, so the two transforms must agree.

use std::fmt::Write as _;

use dfe_transform_vrl::engine::compiler::compile_vrl;
use dfe_transform_vrl::engine::grippo;
use dfe_transform_vrl::engine::runner::run_vrl;
use vrl::compiler::{CompileConfig, Program, compile_with_external, state};
use vrl::value::{ObjectMap, Value};

/// `source` compiled on the stdlib alone, the reference.
fn stdlib(source: &str) -> Program {
    compile_with_external(
        source,
        &vrl::stdlib::all(),
        &state::ExternalEnv::default(),
        CompileConfig::default(),
    )
    .unwrap_or_else(|e| panic!("stdlib compile of {source}: {e:?}"))
    .program
}

/// `source` compiled as the transform compiles it, with the grippo swaps.
fn swapped(source: &str) -> Program {
    compile_vrl(source, None)
        .unwrap_or_else(|e| panic!("compile of {source}: {e}"))
        .program
}

/// A record holding `v`.
fn record(v: Value) -> Value {
    Value::Object(ObjectMap::from([("v".into(), v)]))
}

/// What a program gives for a record, its error text included.
fn outcome(program: &Program, v: &Value) -> Result<Value, String> {
    run_vrl(program, &mut record(v.clone())).map_err(|e| e.to_string())
}

/// Counts of one program over many records, and the first differences.
#[derive(Default)]
struct Tally {
    values: usize,
    errors: usize,
    differ_on_value: usize,
    differ_on_error: usize,
    /// Calls the grippo path left to the stdlib.
    fallbacks: u64,
    first: Vec<String>,
}

impl Tally {
    fn total(&self) -> usize {
        self.values + self.errors
    }

    fn differ(&self) -> usize {
        self.differ_on_value + self.differ_on_error
    }
}

/// Run `source` both ways over `inputs`, counting agreement split by whether
/// the stdlib gave a value or an error.
fn compare(source: &str, inputs: impl IntoIterator<Item = Value>) -> Tally {
    let reference = stdlib(source);
    let ours = swapped(source);
    let mut tally = Tally::default();
    let fallbacks = grippo::fallbacks();
    for v in inputs {
        let want = outcome(&reference, &v);
        let got = outcome(&ours, &v);
        let same = want == got;
        match (is_error(&want), same) {
            (false, true) => tally.values += 1,
            (true, true) => tally.errors += 1,
            (false, false) => {
                tally.values += 1;
                tally.differ_on_value += 1;
            }
            (true, false) => {
                tally.errors += 1;
                tally.differ_on_error += 1;
            }
        }
        if !same && tally.first.len() < 8 {
            tally
                .first
                .push(format!("input {v:?}\n  stdlib {want:?}\n  grippo {got:?}"));
        }
    }
    tally.fallbacks = grippo::fallbacks() - fallbacks;
    tally
}

/// The stdlib failed the call: the program failed, or it caught the error as
/// the `[out, err]` pair the error-assigning programs return.
fn is_error(outcome: &Result<Value, String>) -> bool {
    match outcome {
        Err(_) => true,
        Ok(Value::Array(pair)) if pair.len() == 2 => !pair[1].is_null(),
        Ok(_) => false,
    }
}

/// One line per program, for the probe log.
fn report(name: &str, tally: &Tally) -> String {
    let mut line = format!(
        "{name}: {} records, {} values, {} errors, {} left to the stdlib, {} differ ({} on stdlib values, {} on stdlib errors)",
        tally.total(),
        tally.values,
        tally.errors,
        tally.fallbacks,
        tally.differ(),
        tally.differ_on_value,
        tally.differ_on_error,
    );
    for example in &tally.first {
        let _ = write!(line, "\n  {example}");
    }
    line
}

/// A seeded xorshift64, so a failing record replays.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    /// Up to `max` picks from `parts`, joined.
    fn text(&mut self, parts: &[&str], max: usize) -> String {
        let len = self.below(max + 1);
        (0..len).map(|_| parts[self.below(parts.len())]).collect()
    }
}

/// Records each generated program reads, per program.
const PROBE_RECORDS: usize = 10_000;

/// Assert every program agrees, after printing every tally.
fn assert_all_agree(results: &[(String, Tally)]) {
    let lines: Vec<String> = results.iter().map(|(n, t)| report(n, t)).collect();
    println!("{}", lines.join("\n"));
    let differ: usize = results.iter().map(|(_, t)| t.differ()).sum();
    assert_eq!(differ, 0, "{}", lines.join("\n"));
}

/// Generated byte strings, invalid UTF-8 included, from `parts`.
fn byte_records(rng: &mut Rng, parts: &[&[u8]], max: usize) -> Vec<Value> {
    byte_records_n(rng, parts, max, PROBE_RECORDS)
}

/// `count` generated byte strings.
fn byte_records_n(rng: &mut Rng, parts: &[&[u8]], max: usize, count: usize) -> Vec<Value> {
    (0..count)
        .map(|_| {
            let len = rng.below(max + 1);
            let bytes: Vec<u8> = (0..len)
                .flat_map(|_| parts[rng.below(parts.len())].iter().copied())
                .collect();
            Value::Bytes(bytes.into())
        })
        .collect()
}

// ---------------------------------------------------------------------------
// parse_csv
// ---------------------------------------------------------------------------

/// The stdlib's own `parse_csv` test records, and the filebeat Umbrella shape.
const CSV_FIXED: &[&[u8]] = &[
    b"foo,bar,\"foo \"\", bar\"",
    b"foo,b\xFFar",
    b"foo bar",
    b"foo",
    b"",
    b"first,line\nsecond,line,with,more,fields",
    b"\"2026-03-04 09:15:22\",\"alice.example\",\"alice.example,Laptop 17\",\"192.0.2.10\",\"198.51.100.7\",\"Allowed\",\"1 (A)\",\"NOERROR\",\"www.example.net.\",\"Business Services,Search Engines\",\"Office Policy\",\"AD Users, Roaming Computers\",\"\"",
    b"\xef\xbb\xbfa,b",
    b"\n\na,b\nc",
    b"\r\na,b",
    b"a,\"b\r\nc\",d",
];

#[test]
fn parse_csv_agrees_with_the_stdlib() {
    const PARTS: &[&[u8]] = &[
        b"a",
        b"bc",
        b",",
        b",",
        b" ",
        b";",
        b"\"",
        b"\"\"",
        b"\n",
        b"\r",
        b"\r\n",
        b"\t",
        b"\xef\xbb\xbf",
        b"\xff",
        b"\xc3\xa9",
        b"\\",
        b"'",
        b"\0",
    ];
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let mut results = Vec::new();
    for call in [
        r"parse_csv(.v)",
        r#"parse_csv(.v, delimiter: ",")"#,
        r#"parse_csv(.v, delimiter: ";")"#,
        r#"parse_csv(.v, delimiter: " ")"#,
        r#"parse_csv(.v, delimiter: "\t")"#,
    ] {
        let source = format!("out, err = {call}\n[out, err]");
        let fixed = CSV_FIXED.iter().map(|b| Value::Bytes(b.to_vec().into()));
        let generated = byte_records(&mut rng, PARTS, 24);
        results.push((call.to_owned(), compare(&source, fixed.chain(generated))));
    }
    assert_all_agree(&results);
}

/// The filebeat pipeline's shape: the record comes from `replace!`, which
/// doesn't resolve twice alike, so the grippo path has to settle every call.
#[test]
fn parse_csv_of_a_computed_string_agrees_with_the_stdlib() {
    const PARTS: &[&[u8]] = &[b"a", b",", b"\"", b", ", b"\", \"", b"\n", b"\r"];
    let mut rng = Rng(0xd1b5_4a32_d192_ed03);
    let source = r#"out, err = parse_csv(replace!(.v, r'", "', s'","'))
[out, err]"#;
    let generated = byte_records(&mut rng, PARTS, 24);
    let fixed = CSV_FIXED.iter().map(|b| Value::Bytes(b.to_vec().into()));
    let tally = compare(source, fixed.chain(generated));
    assert_eq!(tally.fallbacks, 0, "{}", report(source, &tally));
    assert_all_agree(&[(source.to_owned(), tally)]);
}

// ---------------------------------------------------------------------------
// replace
// ---------------------------------------------------------------------------

/// Every regex literal the filebeat pipeline and the tests call regex
/// functions with, then ones that reach empty matches, case folding, Unicode
/// classes and unmatched groups.
const REGEXES: &[&str] = &[
    r#"", ""#,
    r"[-:.]",
    r"[:.]",
    r"^<134>1 \d{9,10}\.\d+ ",
    r"^<\d{1,3}>",
    r"^0*(?P<suffix>[0-9]+)",
    r"^\d+ \(",
    r"^\d+$",
    r"^\d+\.\d+\.\d+\.\d+$",
    r#"^"?(\d{4}-\d{2}-\d{2} |\d+",")"#,
    r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}",
    r"^(?P<level>\w+) (?P<msg>.*)$",
    r"[\+-]?[0-9]{1,2}:?[0-9]{2}",
    r"(?<abbreviation>[A-Z]{3,4}+)$",
    r"\.$",
    r" {2,}",
    r"%[A-Z][A-Z0-9_-]*-\d-[A-Z0-9_]+",
    r"\n",
    r".*\.(?P<extension>[a-zA-Z0-9_\-]+)$",
    r",\s*",
    r"\s",
    r"a*",
    r"\b",
    r"(?i)é|A",
    r"(a)|(b)",
    r"(?m)^\w$",
    r".",
];

/// Record parts the regex probes join, an invalid UTF-8 byte included.
const REGEX_PARTS: &[&[u8]] = &[
    b"a",
    b"A",
    b"b",
    b"0",
    b"9",
    b"42",
    b":",
    b".",
    b"-",
    b"+",
    b" ",
    b"  ",
    b"\n",
    b",",
    b"\"",
    b"\xc3\xa9",
    b"\xc3\x89",
    b"\xff",
    b"_",
    b"<134>",
    b"%",
    b"ABC",
    b"2026-03-04 09:15:22",
    b"(",
    b"\xe2\x80\xa8",
];

/// Records each regex reads, so each replacement reads more than 40,000.
const RECORDS_PER_REGEX: usize = 2_000;

/// One regex call over every regex in [`REGEXES`], each on generated records.
fn regex_probe(name: &str, call: impl Fn(&str) -> String, seed: u64) -> Vec<(String, Tally)> {
    let mut rng = Rng(seed);
    REGEXES
        .iter()
        .map(|regex| {
            let source = call(regex);
            let records = byte_records_n(&mut rng, REGEX_PARTS, 12, RECORDS_PER_REGEX);
            (format!("{name} r'{regex}'"), compare(&source, records))
        })
        .collect()
}

#[test]
fn replace_agrees_with_the_stdlib() {
    let mut results = Vec::new();
    for (with, count) in [
        ("-", ""),
        ("$suffix", ""),
        ("$1_x${1}x$$", ""),
        ("<$0>", ", count: 1"),
        ("_", ", count: 2"),
        ("_", ", count: 0"),
    ] {
        results.extend(regex_probe(
            &format!("replace with {with:?}{count}"),
            |regex| format!("out, err = replace(.v, r'{regex}', {with:?}{count})\n[out, err]"),
            0x9e37_79b9_0000_0002,
        ));
    }
    assert_all_agree(&results);
}

/// The filebeat shape: the record comes from `string!`, a string the program
/// computes, so the grippo path settles every call.
#[test]
fn replace_on_a_computed_string_agrees_with_the_stdlib() {
    let calls = [
        r#"replace(string!(.v), r'[-:.]', "-")"#,
        r#"replace(string!(.v), r'^0*(?P<suffix>[0-9]+)', "$suffix")"#,
        r#"replace(string!(.v), r'", "', s'","')"#,
    ];
    let mut rng = Rng(0x9e37_79b9_0000_0005);
    let mut results = Vec::new();
    for call in calls {
        let source = format!("[{call}, null]");
        let tally = compare(&source, byte_records(&mut rng, REGEX_PARTS, 12));
        assert_eq!(tally.fallbacks, 0, "{}", report(call, &tally));
        results.push((call.to_owned(), tally));
    }
    assert_all_agree(&results);
}

// ---------------------------------------------------------------------------
// parse_timestamp
// ---------------------------------------------------------------------------

/// Every format the filebeat pipeline reads with, as its `join!` builds them.
const TIME_FORMATS: &[&str] = &[
    "%s%.f %:z",
    "%s%.f",
    "%b %d %Y %H:%M:%S.%3f  %:z",
    "%b %d %Y %H:%M:%S.%3f",
    "%b %d %Y %H:%M:%S.%3f %:z",
    "%b %d %Y %H:%M:%S  %:z",
    "%b %d %Y %H:%M:%S",
    "%b %d %Y %H:%M:%S %:z",
    "%b %d %H:%M:%S.%3f  %:z %Y",
    "%b %d %H:%M:%S.%3f %Y",
    "%b %d %H:%M:%S.%3f %:z %Y",
    "%b %d %H:%M:%S  %:z %Y",
    "%b %d %H:%M:%S %Y",
    "%b %d %H:%M:%S %:z %Y",
    "%Y-%m-%d %H:%M:%S",
    "%+",
    "%d/%m/%Y:%H:%M:%S %z",
];

/// Text a timestamp record gets bent by: spaces, digits, signs, letters.
const TIME_EDITS: &[&str] = &[
    " ", "  ", "0", "9", ".", ":", "+", "-", "+ ", "- ", "-0", "+1", "Z", "x", "jan", "\t", "",
];

/// A record near the shape `format` reads: an instant written in it, then
/// bent by one of the edits a log line carries.
fn timestamp_text(rng: &mut Rng, format: &str) -> String {
    let seconds = (rng.next() % 8_000_000_000) as i64 - 1_000_000_000;
    let nanos = (rng.next() % 1_000_000_000) as u32;
    let offset = chrono::FixedOffset::east_opt(((rng.next() % 101) as i32 - 50) * 900)
        .unwrap_or_else(|| chrono::FixedOffset::east_opt(0).unwrap());
    let instant = chrono::DateTime::from_timestamp(seconds, nanos)
        .unwrap()
        .with_timezone(&offset);
    // chrono can't write a specifier it has no item for, such as `%Q`, and
    // the record is then what it wrote up to it.
    let mut text = String::new();
    let _ = write!(text, "{}", instant.format(format));
    match rng.below(8) {
        0..=2 => {}
        3 if !text.is_empty() => {
            let at = rng.below(text.len());
            if text.is_char_boundary(at) && text.is_char_boundary(at + 1) {
                text.replace_range(at..=at, TIME_EDITS[rng.below(TIME_EDITS.len())]);
            }
        }
        4 => {
            let at = rng.below(text.len() + 1);
            if text.is_char_boundary(at) {
                text.insert_str(at, TIME_EDITS[rng.below(TIME_EDITS.len())]);
            }
        }
        5 => text = text.replacen(' ', "", 1),
        6 => text = text.replacen(" 0", " ", 1),
        _ => text = text.replacen('.', &format!(".{}", rng.below(1000)), 1),
    }
    text
}

#[test]
fn parse_timestamp_agrees_with_the_stdlib() {
    let mut rng = Rng(0x5851_f42d_4c95_7f2d);
    let mut results = Vec::new();
    for format in TIME_FORMATS {
        let source = format!("out, err = parse_timestamp(.v, format: {format:?})\n[out, err]");
        let records: Vec<Value> = (0..6_000)
            .map(|_| Value::from(timestamp_text(&mut rng, format)))
            .collect();
        results.push(((*format).to_owned(), compare(&source, records)));
    }
    assert_all_agree(&results);
}

/// The filebeat shape: format and record built by `join!`, and a named zone,
/// which goes to vrl's own conversion.
#[test]
fn parse_timestamp_of_joined_parts_agrees_with_the_stdlib() {
    let mut rng = Rng(0x2545_f491_0000_0006);
    let calls = [
        r#"parse_timestamp(value: join!(value: [.v, "+10:00"], separator: " "), format: join!(value: ["%b %d %Y %H:%M:%S.%3f ", "%:z"], separator: " "))"#,
        r#"parse_timestamp(value: join!(value: [.v], separator: " "), format: join!(value: ["%b %d %Y %H:%M:%S.%3f"], separator: " "), timezone: "Australia/Sydney")"#,
    ];
    let mut results = Vec::new();
    for call in calls {
        let source = format!("out, err = {call}\n[out, err]");
        let records: Vec<Value> = (0..20_000)
            .map(|_| Value::from(timestamp_text(&mut rng, "%b %d %Y %H:%M:%S.%3f")))
            .collect();
        results.push((call.to_owned(), compare(&source, records)));
    }
    assert_all_agree(&results);
}

/// Formats past the filebeat set: each specifier family chrono reads, the
/// zone forms vrl splits on, and specifiers chrono has no item for.
const TIME_EDGE_FORMATS: &[&str] = &[
    "%Y-%m-%d %H:%M:%S %Z",
    "%s %Z",
    "%s %z",
    "%s %:z",
    "%Y-%m-%d %H:%M:%S %::z",
    "%Y-%m-%d %H:%M:%S %:::z",
    "%Y-%m-%d %H:%M:%S %#z",
    "%Y-%m-%d %H:%M:%S %z",
    "%Y-%m-%dT%H:%M:%S%.3f%:z",
    "%Y-%m-%dT%H:%M:%S%z",
    "%a, %d %b %Y %H:%M:%S %z",
    "%s",
    "%s.%3f",
    "%s%.6f",
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S.%3f",
    "%Y-%m-%d %H:%M:%S.%6f",
    "%Y-%m-%d %H:%M:%S.%9f",
    "%Y-%m-%d %H:%M:%S%.9f",
    "%F %T",
    "%v %T",
    "%D %r",
    "%x %X",
    "%c",
    "%A %B %e %Y %I:%M:%S %p",
    "%Y-%m-%d %l:%M:%S %P",
    "%Y-%m-%d %k:%M:%S",
    "%y%m%d%H%M%S",
    "%C%y-%m-%d %R",
    "%Y%j %H%M",
    "%G-W%V-%u %T",
    "%Y %U %w %T",
    "%Y %W %a %T",
    "%Y-%m-%d%n%H:%M:%S%t",
    "%Y-%m-%d %H:%M:%S%%",
    "%b %d %H:%M:%S",
    "%H:%M:%S",
    "%Y-%m-%d %H:%M:%S %Q",
    "%Y-%m-%d %H:%M:%S %Ez",
];

/// Records for the edge formats a random instant rarely writes: zone names,
/// offsets with seconds, signs and fractions chrono reads its own way.
const TIME_EDGE_TEXTS: &[&str] = &[
    "2026-12-11 10:00:00 UTC",
    "2026-12-11 10:00:00 AEST",
    "2026-12-11 10:00:00 +10:00",
    "2026-12-11 10:00:00 +00:00",
    "2026-12-11 10:00:00 +10:00:00",
    "2026-12-11 10:00:00 +00:00:00",
    "2026-12-11 10:00:00 -03:15:20",
    "2026-12-11 10:00:00 +0930",
    "2026-12-11 10:00:00 +09 30",
    "2026-12-11 10:00:00 +09::30",
    "2026-12-11 10:00:00 Z",
    "2026-12-11 10:00:00 z",
    "2026-12-11 10:00:00",
    "2026-12-11 10:00:00.5",
    "2026-12-11 10:00:00.123456789",
    "2026-12-11T10:00:00.123+10:00",
    "+2026-12-11 10:00:00",
    "+ 2026-12-11 10:00:00",
    "-0001-12-11 10:00:00",
    "1765447200",
    "1765447200 UTC",
    "1765447200 +10:00",
    "-1765447200",
    "+1765447200",
    "1765447200.123",
    "1765447200.5",
    "Dec 11 10:00:00",
    "10:00:00",
    "",
];

#[test]
fn parse_timestamp_of_edge_formats_agrees_with_the_stdlib() {
    let mut rng = Rng(0x1f83_d9ab_fb41_bd6b);
    let mut results = Vec::new();
    for format in TIME_EDGE_FORMATS {
        let source = format!("out, err = parse_timestamp(.v, format: {format:?})\n[out, err]");
        let fixed = TIME_EDGE_TEXTS.iter().map(|text| Value::from(*text));
        let records: Vec<Value> = (0..2_000)
            .map(|_| Value::from(timestamp_text(&mut rng, format)))
            .collect();
        results.push(((*format).to_owned(), compare(&source, fixed.chain(records))));
    }
    assert_all_agree(&results);
}

// ---------------------------------------------------------------------------
// parse_key_value
// ---------------------------------------------------------------------------

/// The settings the filebeat pipeline and the stdlib's own tests call with.
const KV_CALLS: &[&str] = &[
    r#"parse_key_value(.v, key_value_delimiter: "=", field_delimiter: " ", accept_standalone_key: true, whitespace: "strict")"#,
    r#"parse_key_value(.v, key_value_delimiter: ":", field_delimiter: "\n", accept_standalone_key: true, whitespace: "strict")"#,
    r"parse_key_value(.v)",
    r#"parse_key_value(.v, key_value_delimiter: ":", field_delimiter: ",")"#,
    r#"parse_key_value(.v, key_value_delimiter: "--", field_delimiter: "||", accept_standalone_key: false)"#,
    r#"parse_key_value(.v, key_value_delimiter: "=", field_delimiter: " ", accept_standalone_key: false, whitespace: "lenient")"#,
];

/// The stdlib's own `parse_key_value` test lines.
const KV_STDLIB_LINES: &[&str] = &[
    r#"at=info method=GET path=/ host=myapp.herokuapp.com request_id=8601b555-6a83-4c12-8269-97c8e32cdb22 fwd="204.204.204.204" dyno=web.1 connect=1ms service=18ms status=200 bytes=13 tls_version=tls1.1 protocol=http"#,
    r#"level=info msg="Stopping all fetchers" tag=stopping_fetchers id=ConsumerFetcherManager-1382721708341 module=kafka.consumer.ConsumerFetcherManager"#,
    r#"SerialNum=100018002000001906146520 GenTime="2019-10-24 14:25:03" SrcIP=10.10.254.2 DstIP=10.10.254.7 Protocol=UDP SrcPort=137 DstPort=137 PolicyID=3 Action=PERMIT Content="Session Backout""#,
    "foo= bar= tar=data",
    r#""zork one" : "zoog\"zink\"zork"        nonk          : nink"#,
    r#""zork one":"zoog\"zink\"zork", nonk:nink"#,
    r#""zork one" : "zoog\"zink\"zork"  ,      nonk          : nink"#,
    r#""zork one" -- "zoog\"zink\"zork"  ||    nonk          -- nink"#,
    "I am not a valid line.",
    "zork: zoog, nonk: nink norgle: noog",
    r#"zork: zoog, nonk: "nink" norgle: noog"#,
    "To: tom\ntest: \"tom\" test",
    "To: tom\ntest: \"tom test\"  ",
    r#"Cc:"tom" Cc:"bob""#,
    r#"Cc Cc:"bob""#,
    r#"level=info field="escaped tabs \t\t""#,
    r#"level=info field="quote -> \" <-""#,
    r#"level=error field="no quote here """#,
    "level=info =(key)",
    r"argh=no =",
    r"argh=no '=",
    r#"argh="no =""#,
    r#"\="oh boy""#,
];

/// Lines in the shape the filebeat Meraki and Umbrella modules read.
const KV_FILEBEAT_LINES: &[&str] = &[
    "src=10.0.0.5 dst=10.0.0.9 mac=00:11:22:33:44:55 protocol=tcp sport=51515 dport=443 pattern: allow all",
    "radio='1' vap='0' channel='36' rssi='42' aid='1287663578'",
    "url='http://example.com/a?b=c' category0='News' server='93.184.216.34:80'",
    "Name: Office Policy\nStatus: enabled\nRules: 12",
    "Name: Office Policy\nStatus:\nRules: 12 ",
];

#[test]
fn parse_key_value_agrees_with_the_stdlib() {
    const PARTS: &[&str] = &[
        "a", "b", "key", "1", "=", "=", " ", " ", "  ", "\"", "'", "\\", ":", "\n", ",", "\t",
        "--", "||", ".", "[", "]", "é", "x y", "=\"", "\" ", "\\\"",
    ];
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let mut results = Vec::new();
    for call in KV_CALLS {
        let source = format!("out, err = {call}\n[out, err]");
        let fixed = KV_STDLIB_LINES
            .iter()
            .chain(KV_FILEBEAT_LINES)
            .map(|line| Value::from(*line));
        let generated: Vec<Value> = (0..PROBE_RECORDS)
            .map(|_| Value::from(rng.text(PARTS, 16)))
            .collect();
        results.push(((*call).to_owned(), compare(&source, fixed.chain(generated))));
    }
    assert_all_agree(&results);
}
