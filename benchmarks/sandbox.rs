fn main() {
    match relayrs::bench::bench_wasm_cold_start(2_000) {
        Ok((p, pooling, iso)) => {
            println!(
                "{}",
                serde_json::json!({
                    "p50_us": p.p50_us(),
                    "p95_us": p.p95_us(),
                    "p99_us": p.p99_us(),
                    "count": p.count,
                    "pooling": pooling,
                    "isolation": iso,
                })
            );
        }
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(1);
        }
    }
}
