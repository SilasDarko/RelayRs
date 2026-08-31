fn main() {
    match relayrs::bench::bench_context_tiers() {
        Ok((promo, evict, hot, cold, admit, persist, promote)) => {
            println!(
                "{}",
                serde_json::json!({
                    "promotions": promo,
                    "evictions": evict,
                    "hot_bytes": hot,
                    "cold_bytes": cold,
                    "admit_hot_p50_ns": admit.p50_ns,
                    "persist_cold_p50_ns": persist.p50_ns,
                    "promote_p50_ns": promote.p50_ns,
                })
            );
        }
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(1);
        }
    }
}
