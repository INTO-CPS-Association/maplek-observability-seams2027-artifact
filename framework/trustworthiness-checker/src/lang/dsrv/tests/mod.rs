//! DSRV language suites spanning parsing, expansion, checking and execution.
//! Checker-internal tests live under `type_checker::tests`; these exercise the
//! language features through the public pipeline and shared execution fixtures.

mod casts;
mod constants;
#[path = "../duration_literal_tests.rs"]
mod duration_literals;
#[path = "../equation_where_tests.rs"]
mod equation_where;
mod generics;
mod lexical;
#[path = "../library_coherence_tests.rs"]
mod library_coherence;
#[path = "../local_stream_tests.rs"]
mod local_streams;
mod matches;
mod modules;
mod newtypes;
mod std_option;
#[path = "../std_timing_tests.rs"]
mod std_timing;
#[path = "../stream_function_tests.rs"]
mod stream_functions;
#[path = "../struct_update_tests.rs"]
mod struct_updates;
mod tagged_unions;
mod validation;
mod warnings;

mod support;
