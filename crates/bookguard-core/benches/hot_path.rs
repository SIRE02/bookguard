#![forbid(unsafe_code)]

use bookguard_core::{BenchConfig, run_hot_path_benchmark};

fn main() {
    let config = BenchConfig::default_btc();
    match run_hot_path_benchmark(&config) {
        Ok(report) => println!("{}", report.format_text()),
        Err(err) => {
            eprintln!("hot_path bench failed: {err}");
            std::process::exit(1);
        }
    }
}
