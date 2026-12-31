//! Run with cargo run --release --example performance --all-features.
//! See docs/performance.md for the decoder source needed on older revisions.
#[cfg(test)]
mod allocations;
mod feed;
mod services;
mod transport;

use std::hint::black_box;
#[cfg(not(test))]
use std::time::{Duration, Instant};

#[cfg(not(test))]
fn measure<T>(name: &str, mut run: impl FnMut() -> T) {
    // Run unselected cases once to preserve the state of the mock connection.
    let mut selected = std::env::args().skip(1).peekable();
    if selected.peek().is_some() && !selected.any(|arg| arg == name) {
        black_box(run());
        return;
    }
    const WINDOW: Duration = Duration::from_millis(100);
    const SAMPLES: usize = 9;
    // Calibrate the loop to amortize clock reads for small messages.
    let mut iterations = 1;
    let mut sample = |n| {
        let start = Instant::now();
        for _ in 0..n {
            black_box(run());
        }
        start.elapsed()
    };
    while sample(iterations) < WINDOW / 2 {
        iterations *= 2;
    }
    let mut times = [0.; SAMPLES];
    for time in &mut times {
        *time = sample(iterations).as_nanos() as f64 / iterations as f64;
    }
    times.sort_by(f64::total_cmp);
    println!("{name:24} {:>10.0} ns", times[SAMPLES / 2]);
}

#[cfg(test)]
use allocations::measure;

#[cfg_attr(test, test)]
#[cfg_attr(test, ignore = "run separately with --ignored --nocapture")]
fn main() {
    measure("setup", transport::connect);
    let (client, wire) = transport::connect();
    feed::run(&client, &wire);
    services::run(client, &wire);
}
