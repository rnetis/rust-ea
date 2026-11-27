//! Local HTTP surface.
//!
//! Phase 1 exposes what exists: health, instruments, current market state, the
//! Prometheus endpoint and the feed dashboard. Routes belonging to later phases
//! answer `501 Not Implemented` with the roadmap phase - they never return an
//! empty success that could be mistaken for working functionality.
//!
//! The server is a deliberately small HTTP/1.1 implementation: loopback only,
//! one request per connection, no chunking. It is replaced by `axum` when the
//! authenticated REST+WebSocket surface of PRD §17 lands.

use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use quant_monitoring::{HealthRegistry, HealthSnapshot};

/// Static description of a configured instrument, for the API and dashboard.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct InstrumentInfo {
    pub symbol: String,
    pub digits: u8,
    pub tick_size: String,
    pub contract_size: String,
    pub tick_value: String,
    pub min_volume: String,
    pub max_volume: String,
    pub volume_step: String,
    pub account_currency: String,
    pub depth_available: bool,
}

#[derive(Clone)]
pub struct AppState {
    pub health: Arc<HealthRegistry>,
    pub instruments: Arc<Vec<InstrumentInfo>>,
    pub account_alias: String,
    pub codec: String,
    pub recording_dir: String,
    pub software_version: String,
}

#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Serve until the listener is dropped or a read fails fatally.
pub async fn serve(listener: TcpListener, state: AppState) -> Result<(), ApiError> {
    loop {
        let (mut socket, peer) = match listener.accept().await {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(error = %e, "api accept failed");
                continue;
            }
        };
        let state = state.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 8 * 1024];
            let n = match tokio::time::timeout(
                std::time::Duration::from_secs(5),
                socket.read(&mut buf),
            )
            .await
            {
                Ok(Ok(n)) => n,
                _ => return,
            };
            let request = String::from_utf8_lossy(&buf[..n]).to_string();
            let (method, path) = parse_request_line(&request);
            let response = route(&state, method, &path);
            let _ = socket.write_all(&response).await;
            let _ = socket.flush().await;
            tracing::debug!(%peer, method, path, "api request");
        });
    }
}

fn parse_request_line(request: &str) -> (&str, String) {
    let mut parts = request.lines().next().unwrap_or("").split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("/");
    // Strip query string and any fragment for routing.
    let path = target.split(['?', '#']).next().unwrap_or("/").to_string();
    (method, path)
}

fn route(state: &AppState, method: &str, path: &str) -> Vec<u8> {
    if method != "GET" && method != "HEAD" {
        return json_response(405, &serde_json::json!({"error": "method_not_allowed"}));
    }
    match path {
        "/" | "/dashboard" => html_response(200, DASHBOARD_HTML),
        "/health" | "/api/v1/health" => {
            let snapshot = state.health.snapshot();
            let code = if snapshot.status == "down" { 503 } else { 200 };
            let mut value = serde_json::to_value(&snapshot).unwrap_or_default();
            if let Some(obj) = value.as_object_mut() {
                obj.insert("account_alias".into(), state.account_alias.clone().into());
                obj.insert(
                    "recording_directory".into(),
                    state.recording_dir.clone().into(),
                );
                obj.insert(
                    "software_version".into(),
                    state.software_version.clone().into(),
                );
                obj.insert("alerts".into(), serde_json::json!(state.health.alerts()));
                obj.insert("phase".into(), serde_json::json!(1));
            }
            json_response(code, &value)
        }
        "/metrics" => text_response(
            200,
            "text/plain; version=0.0.4",
            state.health.render_prometheus(),
        ),
        "/api/v1/instruments" => json_response(
            200,
            &serde_json::json!({
                "instruments": state.instruments.as_ref(),
                "account_alias": state.account_alias,
                "codec": state.codec,
            }),
        ),
        p if p.starts_with("/api/v1/market/") => {
            let symbol = p.trim_start_matches("/api/v1/market/").to_ascii_uppercase();
            market_state(state, &symbol)
        }
        p if p.starts_with("/api/v1/") => not_implemented(p),
        _ => json_response(
            404,
            &serde_json::json!({"error": "not_found", "path": path}),
        ),
    }
}

fn market_state(state: &AppState, symbol: &str) -> Vec<u8> {
    let snapshot: HealthSnapshot = state.health.snapshot();
    let Some(inst) = snapshot.instruments.iter().find(|i| i.symbol == symbol) else {
        return json_response(
            404,
            &serde_json::json!({"error": "unknown_instrument", "symbol": symbol}),
        );
    };
    json_response(
        200,
        &serde_json::json!({
            "symbol": inst.symbol,
            "bid_ticks": inst.bid_ticks,
            "ask_ticks": inst.ask_ticks,
            "spread_ticks": inst.spread_ticks,
            "quote_age_ms": inst.quote_age_ms,
            "book_status": inst.book_status,
            "depth_supported": inst.depth_supported,
            "quotes_received": inst.quotes,
            "books_received": inst.books,
            // Derived features, regimes and forecasts are Phase 2-4 deliverables.
            "features_available": false,
        }),
    )
}

fn not_implemented(path: &str) -> Vec<u8> {
    let (phase, component) = if path.starts_with("/api/v1/features") {
        (2, "feature-engine")
    } else if path.starts_with("/api/v1/regimes") {
        (3, "regime")
    } else if path.starts_with("/api/v1/forecasts") {
        (4, "forecasting")
    } else if path.starts_with("/api/v1/proposals")
        || path.starts_with("/api/v1/positions")
        || path.starts_with("/api/v1/executions")
    {
        (6, "approval/execution")
    } else if path.starts_with("/api/v1/models") {
        (4, "model-registry")
    } else {
        (2, "unknown")
    };
    json_response(
        501,
        &serde_json::json!({
            "error": "not_implemented",
            "component": component,
            "phase": phase,
            "path": path,
        }),
    )
}

fn json_response(status: u16, body: &serde_json::Value) -> Vec<u8> {
    let text = serde_json::to_string_pretty(body).unwrap_or_else(|_| "{}".to_string());
    text_response(status, "application/json", text)
}

fn html_response(status: u16, body: &str) -> Vec<u8> {
    text_response(status, "text/html; charset=utf-8", body.to_string())
}

fn text_response(status: u16, content_type: &str, body: String) -> Vec<u8> {
    let reason = match status {
        200 => "OK",
        404 => "Not Found",
        405 => "Method Not Allowed",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        _ => "OK",
    };
    let mut out = Vec::with_capacity(body.len() + 256);
    out.extend_from_slice(
        format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .as_bytes(),
    );
    out.extend_from_slice(body.as_bytes());
    out
}

/// Minimal live dashboard: polls the health endpoint, shows feed state.
const DASHBOARD_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Quant Feed Health</title>
<style>
:root{color-scheme:dark}
body{margin:0;font:14px/1.45 ui-sans-serif,system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;background:#0b0f14;color:#dbe4ee}
header{padding:18px 22px;border-bottom:1px solid #1e2833;display:flex;align-items:baseline;gap:14px;flex-wrap:wrap}
h1{font-size:16px;margin:0;letter-spacing:.02em;font-weight:600}
#status{font-weight:600;padding:2px 9px;border-radius:999px;font-size:12px;text-transform:uppercase;letter-spacing:.06em}
.ok{background:#123524;color:#5ee2a0}.degraded{background:#3a2f12;color:#f0c454}.down{background:#3a1414;color:#ff7b7b}
main{padding:20px 22px;display:grid;gap:18px;grid-template-columns:repeat(auto-fit,minmax(340px,1fr))}
.card{background:#111820;border:1px solid #1d2733;border-radius:10px;padding:14px 16px}
.card h2{margin:0 0 10px;font-size:13px;font-weight:600;color:#9fb1c5;text-transform:uppercase;letter-spacing:.07em;display:flex;justify-content:space-between}
table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}
th,td{text-align:right;padding:6px 4px;border-bottom:1px solid #1a2330;white-space:nowrap}
th{color:#7f92a6;font-weight:500;font-size:12px}
th:first-child,td:first-child{text-align:left}
td.bad{color:#ff8a8a}
footer{padding:0 22px 24px;color:#63758a;font-size:12px}
code{background:#161f29;padding:1px 5px;border-radius:4px}
</style>
</head>
<body>
<header><h1>Forex Quant — Feed Health</h1><span id="status" class="down">…</span><span id="meta" style="color:#7f92a6"></span></header>
<main>
  <section class="card"><h2>Instruments<span id="ev"></span></h2>
    <table><thead><tr><th>Symbol</th><th>Bid</th><th>Ask</th><th>Spread</th><th>Quote age</th><th>Depth</th></tr></thead>
    <tbody id="rows"><tr><td colspan="6">waiting…</td></tr></tbody></table>
  </section>
  <section class="card"><h2>Ingestion</h2>
    <table><tbody id="counters"></tbody></table>
  </section>
  <section class="card"><h2>Alerts</h2><ul id="alerts" style="margin:0;padding-left:18px;color:#f0c454"></ul></section>
</main>
<footer>Phase 1 — market data reconstruction and recording. <code>/metrics</code> for Prometheus, <code>/api/v1/health</code> for JSON.</footer>
<script>
const fmt = n => Number(n).toLocaleString('en-US');
async function tick(){
  try{
    const r = await fetch('/api/v1/health',{cache:'no-store'});
    const h = await r.json();
    const badge = document.getElementById('status');
    badge.textContent = h.status; badge.className = h.status;
    document.getElementById('meta').textContent =
      `${h.account_alias} · ${h.codec} · up ${h.uptime_seconds}s · ${h.sessions.active} session(s)`;
    document.getElementById('rows').innerHTML = (h.instruments||[]).map(i=>`
      <tr><td>${i.symbol}</td><td>${i.bid_ticks||'—'}</td><td>${i.ask_ticks||'—'}</td>
      <td>${i.spread_ticks>=0?i.spread_ticks:'—'}</td>
      <td class="${i.quote_age_ms>2000||i.quote_age_ms<0?'bad':''}">${i.quote_age_ms<0?'no data':i.quote_age_ms+' ms'}</td>
      <td class="${i.book_status!=='AVAILABLE'?'bad':''}">${i.depth_supported?i.book_status:'n/a'}</td></tr>`).join('');
    const e = h.events||{};
    document.getElementById('counters').innerHTML =
      [['Received',e.received],['Accepted',e.accepted],['Rejected',e.rejected],
       ['Recorded',e.recorded],['Sequence gaps',e.sequence_gaps],['Duplicates',e.duplicates],
       ['Sink errors',e.sink_errors]].map(([k,v])=>`<tr><td>${k}</td><td>${fmt(v||0)}</td></tr>`).join('');
    document.getElementById('ev').textContent = `${fmt(e.recorded||0)} recorded`;
    document.getElementById('alerts').innerHTML = (h.alerts||[]).length
      ? h.alerts.map(a=>`<li>${a}</li>`).join('') : '<li style="color:#5ee2a0">none</li>';
  }catch(err){
    document.getElementById('status').textContent='down';
    document.getElementById('status').className='down';
  }
}
tick(); setInterval(tick, 1000);
</script>
</body></html>"#;

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> AppState {
        let health = Arc::new(HealthRegistry::new(2_000));
        health.register_instrument("EURUSD", false);
        AppState {
            health,
            instruments: Arc::new(vec![InstrumentInfo {
                symbol: "EURUSD".into(),
                digits: 5,
                tick_size: "0.00001".into(),
                contract_size: "100000".into(),
                tick_value: "1".into(),
                min_volume: "0.01".into(),
                max_volume: "50".into(),
                volume_step: "0.01".into(),
                account_currency: "USD".into(),
                depth_available: false,
            }]),
            account_alias: "acct-dev".into(),
            codec: "json".into(),
            recording_dir: "/tmp/rec".into(),
            software_version: "0.1.0".into(),
        }
    }

    fn body(response: &[u8]) -> String {
        let text = String::from_utf8_lossy(response).to_string();
        text.split("\r\n\r\n").nth(1).unwrap_or("").to_string()
    }

    #[test]
    fn health_reports_down_without_a_session() {
        let r = route(&state(), "GET", "/api/v1/health");
        let text = String::from_utf8_lossy(&r);
        assert!(text.starts_with("HTTP/1.1 503"), "{text}");
        assert!(body(&r).contains("\"status\": \"down\""));
    }

    #[test]
    fn dashboard_is_served() {
        let r = route(&state(), "GET", "/");
        assert!(String::from_utf8_lossy(&r).contains("text/html"));
        assert!(body(&r).contains("Forex Quant"));
    }

    #[test]
    fn unknown_market_symbol_is_404() {
        let r = route(&state(), "GET", "/api/v1/market/AUDCAD");
        assert!(String::from_utf8_lossy(&r).starts_with("HTTP/1.1 404"));
    }

    #[test]
    fn future_routes_answer_501_with_their_phase() {
        for (path, phase) in [
            ("/api/v1/forecasts/EURUSD", 4),
            ("/api/v1/regimes/EURUSD", 3),
            ("/api/v1/proposals", 6),
        ] {
            let r = route(&state(), "GET", path);
            let text = String::from_utf8_lossy(&r);
            assert!(text.starts_with("HTTP/1.1 501"), "{path}: {text}");
            assert!(
                text.contains(&format!("\"phase\": {phase}")),
                "{path}: {text}"
            );
        }
    }

    #[test]
    fn metrics_endpoint_is_prometheus_text() {
        let r = route(&state(), "GET", "/metrics");
        let text = String::from_utf8_lossy(&r);
        assert!(text.contains("text/plain; version=0.0.4"));
        assert!(text.contains("quant_feed_connected"));
    }

    #[test]
    fn request_line_parsing_drops_the_query_string() {
        let (m, p) =
            parse_request_line("GET /api/v1/market/eurusd?x=1 HTTP/1.1\r\nHost: localhost\r\n\r\n");
        assert_eq!(m, "GET");
        assert_eq!(p, "/api/v1/market/eurusd");
    }
}
