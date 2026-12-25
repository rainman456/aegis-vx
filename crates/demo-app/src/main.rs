use std::sync::{Arc, Mutex};

use axum::{
    extract::State,
    routing::{get, post},
    Json, Router,
};
use clap::Parser;
use serde_json::{json, Value};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "demo-app",
    version,
    about = "Aegis-VX demo app: stateful in-memory counter"
)]
struct Args {
    #[arg(long, env = "AEGIS_DEMO_BIND", default_value = "127.0.0.1:8080")]
    bind: String,
    #[arg(long, env = "AEGIS_DEMO_CRASH")]
    enable_crash: bool,
    #[arg(long, env = "AEGIS_DEMO_RECORD")]
    record: bool,
}

#[derive(Clone)]
struct AppState {
    counter: Arc<Mutex<u64>>,
    events: Option<Arc<std::net::UdpSocket>>,
}
impl AppState {
    fn record(&self, kind: u64, seq: u64, wait_us: u64) {
        if let Some(socket) = &self.events {
            // Best effort. Telemetry must not block the request path.
            let _ = socket.send_to(
                format!("[{kind},{seq},{wait_us}]").as_bytes(),
                "127.0.0.1:9101",
            );
        }
    }
}

async fn health() -> &'static str {
    "ok"
}

async fn get_state(State(app): State<AppState>) -> Json<Value> {
    let counter = *app.counter.lock().unwrap();
    Json(json!({ "counter": counter }))
}

async fn increment(State(app): State<AppState>) -> Json<Value> {
    let start = std::time::Instant::now();
    let (counter, wait) = {
        let mut counter = app.counter.lock().unwrap();
        let wait = start.elapsed().as_micros() as u64;
        *counter += 1;
        (*counter, wait)
    };
    app.record(1, counter, wait);
    Json(json!({"counter":counter}))
}

async fn simulate_crash(State(app): State<AppState>) -> &'static str {
    app.record(2, *app.counter.lock().unwrap(), 0);
    tracing::error!("simulate-crash called: aborting process (SIGABRT)");
    std::process::abort();
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let state = AppState {
        counter: Arc::new(Mutex::new(0)),
        events: if args.record {
            let socket = std::net::UdpSocket::bind("127.0.0.1:0")?;
            socket.set_nonblocking(true)?;
            Some(Arc::new(socket))
        } else {
            None
        },
    };
    state.record(0, 0, 0);
    let mut app = Router::new()
        .route("/health", get(health))
        .route("/state", get(get_state))
        .route("/increment", post(increment));
    if args.enable_crash {
        app = app.route("/simulate-crash", post(simulate_crash));
    }
    let app = app.with_state(state);

    let listener = tokio::net::TcpListener::bind(&args.bind).await?;
    tracing::info!(bind = %args.bind, "demo-app listening");
    axum::serve(listener, app).await?;
    Ok(())
}
