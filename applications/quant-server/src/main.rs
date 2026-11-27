//! `quant-server` - the quantitative engine process (Phase 2+).
//!
//! This binary intentionally does almost nothing: Phase 1 delivers the market
//! data foundation, and starting a "quant server" that emits no forecasts would
//! be worse than saying so. It exists so the workspace, dependency graph and
//! crate boundaries are real and compile today.
//!
//! Run `mt5-bridge` for the Phase 1 service.

fn main() {
    let phases: [(&str, u8, &str, bool); 11] = [
        ("market data + recording", 1, "mt5-bridge", true),
        ("feature engine", 2, "quant-feature-engine", false),
        ("statistics", 2, "quant-statistics", false),
        ("volatility", 3, "quant-volatility", false),
        ("regime detection", 3, "quant-regime", false),
        ("nonlinear dynamics", 3, "quant-nonlinear", false),
        ("forecasting", 4, "quant-forecasting", false),
        ("calibration", 4, "quant-calibration", false),
        ("decision engine", 5, "quant-decision", false),
        ("risk + approval", 5, "quant-risk / quant-approval", false),
        ("execution", 6, "quant-execution", false),
    ];

    println!("forex-quant · engine process");
    println!("{}", "─".repeat(64));
    println!("{:<26} {:>6}  {:<28} {}", "component", "phase", "crate", "state");
    println!("{}", "─".repeat(64));
    for (name, phase, krate, ready) in phases {
        println!(
            "{name:<26} {phase:>6}  {krate:<28} {}",
            if ready { "implemented" } else { "skeleton" }
        );
    }
    println!("{}", "─".repeat(64));
    println!("Phase 1 service:  cargo run -p quant-mt5-bridge -- --dev");
    println!("Synthetic feed :  cargo run -p quant-sim-client -- --duration-secs 10");
    println!("Verify a record:  cargo run -p quant-replay-cli -- --dir <recording>");
}
