//! Offline load timing, excluding process startup and argument parsing.
use std::{path::Path, time::Instant};

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    assert_eq!(args.len(), 1, "expected connection");
    use runnel_core::destinations::{
        DestinationFlags, DestinationRegistration, ObjectDestinationContract, register,
    };
    use runnel_core::secrets::{Segment, SlashPathSyntax, register_syntax};
    use std::sync::Arc;
    register_syntax(Arc::new(SlashPathSyntax::new(
        "secret-manager",
        &[
            Segment::Literal("projects"),
            Segment::Any,
            Segment::Literal("secrets"),
            Segment::Any,
            Segment::Literal("versions"),
            Segment::Any,
        ],
        Some(1),
    )));
    register(DestinationRegistration {
        destination_type: "gcs",
        contract: Arc::new(ObjectDestinationContract::new("gcs").with_uri_prefix("gs://")),
        flags: DestinationFlags {
            retries_expired_runs: true,
            ..DestinationFlags::default()
        },
        terminal_records: None,
    })
    .unwrap();
    let start = Instant::now();
    let loaded =
        runnel_core::load_connection(Path::new(&args[0]), runnel_core::LoadScope::All, None)
            .unwrap_or_else(|error| panic!("{error}"));
    println!("{:.6}", start.elapsed().as_secs_f64() * 1000.0);
    std::hint::black_box(loaded);
}
