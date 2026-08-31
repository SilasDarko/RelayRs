//! `cargo bench --bench resume` — same numbers as `relayrs bench resume`.

fn main() {
    match relayrs::bench::run_resume() {
        Ok(report) => {
            print!("{}", report.render_text());
            let _ = std::fs::write(
                "resume-report.json",
                serde_json::to_vec_pretty(&report).expect("json"),
            );
        }
        Err(err) => {
            eprintln!("resume bench failed: {err}");
            std::process::exit(1);
        }
    }
}
