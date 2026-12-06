pub mod read;
pub mod task;

use axum::Router;
use axum::routing::{get, post};

use crate::AppState;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/tasks/add-task", post(task::post_add_task))
        .route("/tasks/rename-task", post(task::post_rename_task))
        .route("/tasks/set-completion", post(task::post_set_completion))
        .route("/tasks/delete-task", post(task::post_delete_task))
        .route("/tasks/list-tasks", get(read::list_tasks))
        .route("/tasks/get-task", get(read::get_task))
        .route("/tasks/list-deleted-tasks", get(read::list_deleted_tasks))
}
