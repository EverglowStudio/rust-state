//! Single-session L1a CLI inspector for `RST4` tapes (`cargo run --features recording-core --example replay_cli -- <tape.rst4>`).
use rust_state::recording::{ReplayLimits, WireTape};
use std::{env, fs, process};

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 2 {
        eprintln!("Usage: replay_cli <path/to/tape.rst4>");
        process::exit(2);
    }
    let bytes = fs::read(&args[1]).unwrap_or_else(|err| {
        eprintln!("failed to read {}: {err}", args[1]);
        process::exit(1);
    });
    let tape = WireTape::from_bytes(&bytes, &ReplayLimits::default()).unwrap_or_else(|err| {
        eprintln!("invalid RST4 tape: {err}");
        process::exit(1);
    });
    let h = &tape.header;
    println!("RST4 tape OK ({} bytes)", bytes.len());
    println!("  schema: {}", h.schema);
    println!("  profile: {}", h.profile);
    println!("  session_instance_id: {}", h.session_instance_id);
    println!(
        "  events: {} (window {}..={}, evicted_prefix={})",
        h.event_count, h.first_event_index, h.last_event_index, h.evicted_prefix_events
    );
    println!("  continuity: {:?}", h.continuity);
    println!("  completion: {:?}", h.completion);
    println!("  chunks: {}", h.chunk_directory.len());
    println!("  end_state_hash: {}", h.end_state_hash.is_some());
}
