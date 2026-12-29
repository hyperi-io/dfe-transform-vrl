// Project:   dfe-transform-vrl
// File:      benches/vrl_functions.rs
// Purpose:   Each grippo-backed vrl function against the stdlib's, one binary
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each function `engine::grippo` swaps, as `<row>/stdlib` and
//! `<row>/grippo` in one binary, so the two compare call for call with no
//! build between them. `control/a` and `control/b` run one program compiled
//! twice and must read the same.
//!
//! Compare by instructions, not time, each bench alone:
//!
//! ```text
//! cargo bench --bench vrl_functions --no-run   # prints the executable's path
//! perf stat -e instructions:u <that path> --bench 'kv/grippo' --measurement-time 2
//! ```

#![expect(clippy::panic, reason = "a bench stops on a broken fixture")]

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use dfe_transform_vrl::engine::compiler::compile_vrl;
use dfe_transform_vrl::engine::runner::run_vrl;
use vrl::compiler::{CompileConfig, Program, compile_with_external, state};
use vrl::value::{ObjectMap, Value};

/// One row: a program over `.v`, and the record it reads.
struct Row {
    name: &'static str,
    source: &'static str,
    v: &'static str,
}

const ROWS: &[Row] = &[
    Row {
        name: "kv",
        source: r#".out = parse_key_value(.v, key_value_delimiter: "=", field_delimiter: " ", accept_standalone_key: true, whitespace: "strict") ?? null"#,
        v: "src=10.0.0.5 dst=10.0.0.9 mac=00:11:22:33:44:55 protocol=tcp sport=51515 dport=443 radio='1' vap='0' channel='36' rssi='42'",
    },
    Row {
        name: "csv",
        source: r#".out = parse_csv(replace!(.v, r'", "', s'","')) ?? null"#,
        v: r#""2026-03-04 09:15:22","alice.example","alice.example,Laptop 17","192.0.2.10","198.51.100.7","Allowed","1 (A)","NOERROR","www.example.net.","Business Services,Search Engines","Office Policy","AD Users, Roaming Computers","""#,
    },
    Row {
        name: "csv_alone",
        source: r".out = parse_csv(string!(.v)) ?? null",
        v: r#""2026-03-04 09:15:22","alice.example","alice.example,Laptop 17","192.0.2.10","198.51.100.7","Allowed","1 (A)","NOERROR","www.example.net.","Business Services,Search Engines","Office Policy","AD Users, Roaming Computers","""#,
    },
    Row {
        name: "replace_class",
        source: r#".out = replace(string!(.v), r'[-:.]', "-")"#,
        v: "00:11:22:33:44:55",
    },
    Row {
        name: "replace_group",
        source: r#".out = replace(string!(.v), r'^0*(?P<suffix>[0-9]+)', "$suffix")"#,
        v: "000443",
    },
    Row {
        name: "timestamp_epoch",
        source: r#".out = parse_timestamp(value: join!(value: [.v, "+00:00"], separator: " "), format: join!(value: ["%s%.f", "%:z"], separator: " ")) ?? null"#,
        v: "1772615722.123456789",
    },
    Row {
        name: "timestamp_cisco",
        source: r#".out = parse_timestamp(value: join!(value: [.v], separator: " "), format: join!(value: ["%b %d %Y %H:%M:%S.%3f"], separator: " ")) ?? null"#,
        v: "Mar 04 2026 09:15:22.123",
    },
    Row {
        name: "timestamp_umbrella",
        source: r#".out = parse_timestamp(value: join!(value: [.v], separator: " "), format: join!(value: ["%Y-%m-%d %H:%M:%S"], separator: " ")) ?? null"#,
        v: "2026-03-04 09:15:22",
    },
];

/// The control program: no swapped function in it.
const CONTROL: &str = r".out = upcase(string!(.v))";

fn stdlib(source: &str) -> Program {
    compile_with_external(
        source,
        &vrl::stdlib::all(),
        &state::ExternalEnv::default(),
        CompileConfig::default(),
    )
    .unwrap_or_else(|e| panic!("{source}: {e:?}"))
    .program
}

fn swapped(source: &str) -> Program {
    compile_vrl(source, None)
        .unwrap_or_else(|e| panic!("{source}: {e}"))
        .program
}

fn record(v: &str) -> Value {
    Value::Object(ObjectMap::from([("v".into(), Value::from(v))]))
}

fn bench(c: &mut Criterion, name: &str, program: &Program, v: &str) {
    let mut event = record(v);
    // A program that fails would otherwise be timed as if it ran.
    run_vrl(program, &mut event).unwrap_or_else(|e| panic!("{name}: {e}"));
    c.bench_function(name, |b| {
        b.iter(|| run_vrl(black_box(program), black_box(&mut event)));
    });
}

fn functions(c: &mut Criterion) {
    let control = "control dfe-transform-vrl";
    bench(c, "control/a", &stdlib(CONTROL), control);
    bench(c, "control/b", &stdlib(CONTROL), control);
    for row in ROWS {
        bench(
            c,
            &format!("{}/stdlib", row.name),
            &stdlib(row.source),
            row.v,
        );
        bench(
            c,
            &format!("{}/grippo", row.name),
            &swapped(row.source),
            row.v,
        );
    }
}

criterion_group!(vrl_functions, functions);
criterion_main!(vrl_functions);
