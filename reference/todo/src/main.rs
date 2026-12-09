mod dev;
mod error;
mod http;
mod projection;
mod store;
mod tasks;

use std::env;

use axum::Router;
use eventsourcingdb::Client;
use mongodb::Database;
use tower_http::cors::CorsLayer;

use crate::store::Store;

#[derive(Clone)]
pub struct AppState {
    pub store: Store,
    pub db: Database,
}

fn var(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let client = Client::new(var("ESDB_URL", "http://localhost:3000").parse()?, var("ESDB_API_TOKEN", "dev-insecure-token-do-not-use-in-production"));
    let store = Store::new(client, var("EVENT_SOURCE", "https://esdm-extensions.io/todo"));
    let db = mongodb::Client::with_uri_str(var("MONGO_URL", "mongodb://localhost:27017"))
        .await?
        .database(&var("MONGO_DB", "app"));

    tokio::spawn(projection::run(store.clone(), db.clone(), "tasks", tasks::read::project_tasks));
    tokio::spawn(projection::run(store.clone(), db.clone(), "deleted-tasks", tasks::read::project_deleted_tasks));

    let app = Router::new()
        .merge(tasks::router())
        .merge(dev::router())
        .route("/health/ready", axum::routing::get(|| async { axum::Json(serde_json::json!({ "ready": true })) }))
        .layer(CorsLayer::very_permissive())
        .with_state(AppState { store, db });

    let address = format!("0.0.0.0:{}", var("HTTP_PORT", "8080"));
    let listener = tokio::net::TcpListener::bind(&address).await?;
    tracing::info!(%address, "listening");
    axum::serve(listener, app).with_graceful_shutdown(shutdown()).await?;
    Ok(())
}

async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}
