use axum::Json;
use axum::extract::{Query, State};
use eventsourcingdb::Event;
use futures::TryStreamExt;
use mongodb::Database;
use mongodb::bson::{Document, doc};
use mongodb::options::ReplaceOptions;
use serde::Deserialize;
use serde_json::Value;

use super::task::TaskEvent;
use crate::AppState;
use crate::error::ApiError;
use crate::projection::{payload, row_to_json};
use crate::store::DomainEvent;

pub const TASKS: &str = "rm_tasks";
pub const DELETED_TASKS: &str = "rm_deleted_tasks";

fn upsert() -> ReplaceOptions {
    ReplaceOptions::builder().upsert(true).build()
}

pub async fn project_tasks(db: Database, event: Event) -> mongodb::error::Result<()> {
    let rows = db.collection::<Document>(TASKS);
    match TaskEvent::from_wire(event.ty(), payload(&event)) {
        Some(TaskEvent::TaskAdded(e)) => {
            rows.replace_one(doc! { "_id": &e.id }, doc! { "_id": &e.id, "title": &e.title, "completed": false })
                .with_options(upsert())
                .await?;
        }
        Some(TaskEvent::TaskRenamed(e)) => {
            rows.update_one(doc! { "_id": &e.id }, doc! { "$set": { "title": &e.title } }).await?;
        }
        Some(TaskEvent::TaskCompletionChanged(e)) => {
            rows.update_one(doc! { "_id": &e.id }, doc! { "$set": { "completed": e.completed } }).await?;
        }
        Some(TaskEvent::TaskDeleted(e)) => {
            rows.delete_one(doc! { "_id": &e.id }).await?;
        }
        None => {}
    }
    Ok(())
}

pub async fn project_deleted_tasks(db: Database, event: Event) -> mongodb::error::Result<()> {
    if let Some(TaskEvent::TaskDeleted(e)) = TaskEvent::from_wire(event.ty(), payload(&event)) {
        db.collection::<Document>(DELETED_TASKS)
            .replace_one(doc! { "_id": &e.id }, doc! { "_id": &e.id, "title": &e.title })
            .with_options(upsert())
            .await?;
    }
    Ok(())
}

async fn list(app: &AppState, collection: &str, key: &str) -> Result<Json<Vec<Value>>, ApiError> {
    let cursor = app.db.collection::<Document>(collection).find(doc! {}).await.map_err(ApiError::from)?;
    let rows: Vec<Document> = cursor.try_collect().await.map_err(ApiError::from)?;
    Ok(Json(rows.into_iter().map(|row| row_to_json(row, key)).collect()))
}

pub async fn list_tasks(State(app): State<AppState>) -> Result<Json<Vec<Value>>, ApiError> {
    list(&app, TASKS, "id").await
}

pub async fn list_deleted_tasks(State(app): State<AppState>) -> Result<Json<Vec<Value>>, ApiError> {
    list(&app, DELETED_TASKS, "id").await
}

#[derive(Deserialize)]
pub struct GetTask {
    id: String,
}

pub async fn get_task(State(app): State<AppState>, Query(params): Query<GetTask>) -> Result<Json<Value>, ApiError> {
    let row = app
        .db
        .collection::<Document>(TASKS)
        .find_one(doc! { "_id": &params.id })
        .await?;
    row.map(|row| Json(row_to_json(row, "id"))).ok_or_else(|| {
        ApiError::not_found(
            "Tasks not found",
            &[("errorCode", "TASKS_NOT_FOUND"), ("reason", "Could not find Tasks matching the given filter")],
        )
    })
}
