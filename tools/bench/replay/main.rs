// Reuse the counters tool's allocator; it counts Rust allocations on either OS.
// Native Zstd allocations and allocator metadata are outside this measurement.
#[allow(dead_code)]
#[path = "../../memory.rs"]
mod memory;

mod frames;
mod replay;

fn main() {
    replay::run();
}
