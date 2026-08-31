fn main() {
    match relayrs::bench::bench_replay_48h() {
        Ok((events, wall, virt_h, speedup)) => {
            println!(
                "{}",
                serde_json::json!({
                    "events": events,
                    "wall_sec": wall,
                    "virt_hours": virt_h,
                    "speedup": speedup,
                })
            );
        }
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(1);
        }
    }
}
