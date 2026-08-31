fn main() {
    match relayrs::bench::bench_shm(20_000, 64) {
        Ok((ow, rtt, tps)) => {
            let sock = relayrs::bench::bench_socket(5_000).expect("socket");
            println!(
                "{}",
                serde_json::json!({
                    "shm_one_way_p50_ns": ow.p50_ns,
                    "shm_one_way_p95_ns": ow.p95_ns,
                    "shm_one_way_p99_ns": ow.p99_ns,
                    "shm_rtt_p50_ns": rtt.p50_ns,
                    "shm_rtt_p95_ns": rtt.p95_ns,
                    "shm_rtt_p99_ns": rtt.p99_ns,
                    "shm_msgs_per_sec": tps,
                    "socket_rtt_p50_ns": sock.0.p50_ns,
                    "socket_msgs_per_sec": sock.1,
                })
            );
        }
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(1);
        }
    }
}
