use clap::{Parser, Subcommand};
use relayrs::bench;
use relayrs::config::{ReplayMode, RuntimeConfig};
use relayrs::observe::{self, Metrics};
use relayrs::ray::{schedule_or_local, AgentJob};
use relayrs::replay;
use relayrs::runtime::{AgentSpec, Runtime};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser)]
#[command(name = "relayrs", about = "RelayRS low-latency multi-agent runtime")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run N in-process agents for T ticks each.
    Run {
        #[arg(long, default_value_t = 8)]
        agents: u32,
        #[arg(long, default_value_t = 16)]
        ticks: u64,
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        metrics_bind: Option<String>,
        #[arg(long)]
        json_logs: bool,
    },
    /// Replay a recorded journal.
    Replay {
        #[arg(long)]
        journal: PathBuf,
        #[arg(long, default_value = "inject")]
        mode: String,
    },
    /// Inspect a journal as JSONL on stdout.
    Inspect {
        #[arg(long)]
        journal: PathBuf,
    },
    /// Run measurement suites. `resume` writes the full validation artifacts.
    Bench {
        #[arg(value_enum)]
        suite: BenchSuite,
        #[arg(long)]
        json: Option<PathBuf>,
    },
    /// Cross-process shm consumer. Spawned by `bench resume`, not a user command.
    #[command(hide = true, name = "ipc-worker")]
    IpcWorker {
        #[arg(long)]
        ring: PathBuf,
        #[arg(long)]
        ready: PathBuf,
        #[arg(long)]
        samples: PathBuf,
        #[arg(long)]
        payload: usize,
        #[arg(long)]
        count: u32,
        #[arg(long)]
        slot_bytes: usize,
        #[arg(long)]
        slots: usize,
    },
    /// Submit a batch to Ray if reachable, otherwise run locally.
    Ray {
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long, default_value_t = 8)]
        agents: u32,
        #[arg(long, default_value_t = 4)]
        ticks: u64,
    },
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum BenchSuite {
    Resume,
    Sandbox,
    Transport,
    Context,
    Replay,
}

fn main() {
    if let Err(err) = run() {
        eprintln!("relayrs: {err}");
        std::process::exit(1);
    }
}

fn run() -> relayrs::Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Run {
            agents,
            ticks,
            config,
            metrics_bind,
            json_logs,
        } => {
            observe::init_tracing(json_logs);
            let mut cfg = RuntimeConfig::load_or_default(config.as_deref())?;
            cfg.context.max_agents = agents.max(cfg.context.max_agents);
            if let Some(bind) = metrics_bind {
                cfg.observe.metrics_bind = Some(bind);
            }
            let rt = Runtime::bootstrap(cfg)?;
            for i in 0..agents {
                rt.spawn(AgentSpec {
                    name: format!("agent-{i}"),
                    persona: format!("You are RelayRS agent {i}.").into_bytes(),
                })?;
            }
            if let Some(bind) = rt.cfg.observe.metrics_bind.clone() {
                let metrics = rt.metrics.clone();
                std::thread::spawn(move || {
                    let _ = observe::serve_metrics(&bind, metrics);
                });
            }
            let report = rt.run(ticks)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(())
        }
        Cmd::Replay { journal, mode } => {
            observe::init_tracing(false);
            let mode = if mode == "reexecute" {
                ReplayMode::Reexecute
            } else {
                ReplayMode::Inject
            };
            let report = replay::replay(&journal, mode, Arc::new(Metrics::new()))?;
            println!(
                "{}",
                serde_json::json!({
                    "events": report.events,
                    "ticks": report.ticks,
                    "wall_ns": report.wall_ns,
                    "virt_span_ns": report.virt_span_ns,
                    "mismatches": report.mismatches,
                    "mode": format!("{:?}", report.mode),
                })
            );
            Ok(())
        }
        Cmd::Inspect { journal } => {
            for event in replay::read_journal(&journal)? {
                println!("{}", serde_json::to_string(&event)?);
            }
            Ok(())
        }
        Cmd::Bench { suite, json } => {
            observe::init_tracing_with("warn", false);
            match suite {
                BenchSuite::Resume => {
                    let report = bench::run_resume()?;
                    print!("{}", report.render_text());
                    if let Some(path) = json {
                        std::fs::write(path, serde_json::to_vec_pretty(&report)?)?;
                    } else {
                        eprintln!("wrote artifacts under {}", report.artifacts_dir);
                    }
                }
                BenchSuite::Sandbox => {
                    println!("{}", serde_json::to_string_pretty(&bench::wasm::run()?)?);
                }
                BenchSuite::Transport => {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&bench::transport::run()?)?
                    );
                }
                BenchSuite::Context => {
                    println!("{}", serde_json::to_string_pretty(&bench::tiering::run()?)?);
                }
                BenchSuite::Replay => {
                    println!("{}", serde_json::to_string_pretty(&bench::replay::run()?)?);
                }
            }
            Ok(())
        }
        Cmd::IpcWorker {
            ring,
            ready,
            samples,
            payload,
            count,
            slot_bytes,
            slots,
        } => bench::ipc_worker(ring, ready, samples, payload, count, slot_bytes, slots),
        Cmd::Ray {
            endpoint,
            agents,
            ticks,
        } => {
            observe::init_tracing(false);
            let jobs: Vec<AgentJob> = (1..=agents).map(|a| AgentJob { agent: a, ticks }).collect();
            let results = schedule_or_local(endpoint.as_deref(), jobs)?;
            println!("{}", serde_json::to_string_pretty(&results)?);
            Ok(())
        }
    }
}
