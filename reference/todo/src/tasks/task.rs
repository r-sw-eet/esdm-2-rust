use axum::Json;
use axum::extract::State;
use serde::{Deserialize, Serialize};

use crate::AppState;
use crate::error::{ApiError, DomainError};
use crate::http::{Ack, CorrelationId, Input};
use crate::store::{DomainEvent, unchanged_since};

// Variant names come from the model, where events usually repeat the aggregate name.
#[allow(clippy::enum_variant_names)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum TaskEvent {
    #[serde(rename = "todo.task.task-added")]
    TaskAdded(TaskAdded),
    #[serde(rename = "todo.task.task-renamed")]
    TaskRenamed(TaskRenamed),
    #[serde(rename = "todo.task.task-completion-changed")]
    TaskCompletionChanged(TaskCompletionChanged),
    #[serde(rename = "todo.task.task-deleted")]
    TaskDeleted(TaskDeleted),
}

impl DomainEvent for TaskEvent {}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskAdded {
    pub id: String,
    pub title: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskRenamed {
    pub id: String,
    pub title: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskCompletionChanged {
    pub id: String,
    pub completed: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskDeleted {
    pub id: String,
    pub title: String,
}

/// Write model; `status` is the 0001 state machine position, `None` before the first event.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TaskState {
    pub id: String,
    pub title: String,
    pub completed: bool,
    pub status: Option<&'static str>,
}

impl TaskState {
    pub fn apply(&mut self, event: &TaskEvent) {
        match event {
            TaskEvent::TaskAdded(e) => {
                self.id.clone_from(&e.id);
                self.title.clone_from(&e.title);
                self.completed = false;
                self.status = Some("open");
            }
            TaskEvent::TaskRenamed(e) => {
                self.id.clone_from(&e.id);
                self.title.clone_from(&e.title);
            }
            TaskEvent::TaskCompletionChanged(e) => {
                self.id.clone_from(&e.id);
                self.completed = e.completed;
            }
            TaskEvent::TaskDeleted(e) => {
                self.id.clone_from(&e.id);
                self.title.clone_from(&e.title);
                self.status = Some("deleted");
            }
        }
    }

    pub fn fold<'a>(events: impl IntoIterator<Item = &'a TaskEvent>) -> Self {
        let mut state = Self::default();
        for event in events {
            state.apply(event);
        }
        state
    }

    fn admit(&self, command: &'static str, from: &[&str]) -> Result<(), DomainError> {
        match self.status {
            Some(status) if from.contains(&status) => Ok(()),
            status => Err(DomainError::illegal_transition(command, status)),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddTask {
    pub title: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RenameTask {
    pub id: String,
    pub title: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetCompletion {
    pub id: String,
    pub completed: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteTask {
    pub id: String,
}

pub fn add_task(id: &str, command: &AddTask) -> Result<Vec<TaskEvent>, DomainError> {
    Ok(vec![TaskEvent::TaskAdded(TaskAdded { id: id.to_owned(), title: command.title.clone() })])
}

pub fn rename_task(state: &TaskState, command: &RenameTask) -> Result<Vec<TaskEvent>, DomainError> {
    state.admit("rename-task", &["open"])?;
    Ok(vec![TaskEvent::TaskRenamed(TaskRenamed { id: command.id.clone(), title: command.title.clone() })])
}

pub fn set_completion(state: &TaskState, command: &SetCompletion) -> Result<Vec<TaskEvent>, DomainError> {
    state.admit("set-completion", &["open"])?;
    Ok(vec![TaskEvent::TaskCompletionChanged(TaskCompletionChanged {
        id: command.id.clone(),
        completed: command.completed,
    })])
}

pub fn delete_task(state: &TaskState, command: &DeleteTask) -> Result<Vec<TaskEvent>, DomainError> {
    state.admit("delete-task", &["open"])?;
    Ok(vec![TaskEvent::TaskDeleted(TaskDeleted { id: command.id.clone(), title: state.title.clone() })])
}

fn subject(id: &str) -> String {
    format!("/task/{id}")
}

pub async fn post_add_task(
    State(app): State<AppState>,
    CorrelationId(correlation_id): CorrelationId,
    Input(command): Input<AddTask>,
) -> Result<Json<Ack>, ApiError> {
    let id = uuid::Uuid::new_v4().to_string();
    let subject = subject(&id);
    let events = add_task(&id, &command)?;
    app.store
        .append(&subject, &events, vec![unchanged_since(&subject, None)], &correlation_id)
        .await
        .map_err(|e| e.into_api(ApiError::subject_exists))?;
    Ok(Json(Ack { id }))
}

/// Load, decide, append guarded by the read position: the shared path of every mutate command.
async fn mutate<C>(
    app: &AppState,
    id: &str,
    command: &C,
    correlation_id: &str,
    decide: fn(&TaskState, &C) -> Result<Vec<TaskEvent>, DomainError>,
) -> Result<Json<Ack>, ApiError> {
    let subject = subject(id);
    let loaded = app.store.load::<TaskEvent>(&subject).await?;
    let state = TaskState::fold(&loaded.events);
    let events = decide(&state, command)?;
    // Decide first: a state machine refuses an unknown subject as "undefined" (409), not 404.
    let Some(last_event_id) = loaded.last_event_id.as_deref() else {
        return Err(ApiError::subject_not_found());
    };
    app.store
        .append(&subject, &events, vec![unchanged_since(&subject, Some(last_event_id))], correlation_id)
        .await
        .map_err(|e| e.into_api(ApiError::concurrency))?;
    Ok(Json(Ack { id: id.to_owned() }))
}

pub async fn post_rename_task(
    State(app): State<AppState>,
    CorrelationId(correlation_id): CorrelationId,
    Input(command): Input<RenameTask>,
) -> Result<Json<Ack>, ApiError> {
    mutate(&app, &command.id, &command, &correlation_id, rename_task).await
}

pub async fn post_set_completion(
    State(app): State<AppState>,
    CorrelationId(correlation_id): CorrelationId,
    Input(command): Input<SetCompletion>,
) -> Result<Json<Ack>, ApiError> {
    mutate(&app, &command.id, &command, &correlation_id, set_completion).await
}

pub async fn post_delete_task(
    State(app): State<AppState>,
    CorrelationId(correlation_id): CorrelationId,
    Input(command): Input<DeleteTask>,
) -> Result<Json<Ack>, ApiError> {
    mutate(&app, &command.id, &command, &correlation_id, delete_task).await
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "11111111-1111-1111-1111-111111111111";

    fn added(title: &str) -> TaskEvent {
        TaskEvent::TaskAdded(TaskAdded { id: ID.into(), title: title.into() })
    }

    #[test]
    fn add_a_task() {
        let events = add_task(ID, &AddTask { title: "Buy milk".into() }).unwrap();
        assert_eq!(events, vec![added("Buy milk")]);
    }

    #[test]
    fn rename_an_existing_task() {
        let state = TaskState::fold(&[added("Buy milk")]);
        let events = rename_task(&state, &RenameTask { id: ID.into(), title: "Buy oat milk".into() }).unwrap();
        assert_eq!(events, vec![TaskEvent::TaskRenamed(TaskRenamed { id: ID.into(), title: "Buy oat milk".into() })]);
    }

    #[test]
    fn complete_a_task() {
        let state = TaskState::fold(&[added("Buy milk")]);
        let events = set_completion(&state, &SetCompletion { id: ID.into(), completed: true }).unwrap();
        assert_eq!(
            events,
            vec![TaskEvent::TaskCompletionChanged(TaskCompletionChanged { id: ID.into(), completed: true })]
        );
    }

    #[test]
    fn delete_a_task() {
        let state = TaskState::fold(&[added("Buy milk")]);
        let events = delete_task(&state, &DeleteTask { id: ID.into() }).unwrap();
        assert_eq!(events, vec![TaskEvent::TaskDeleted(TaskDeleted { id: ID.into(), title: "Buy milk".into() })]);
    }

    #[test]
    fn reject_renaming_a_deleted_task() {
        let deleted = TaskEvent::TaskDeleted(TaskDeleted { id: ID.into(), title: "Buy milk".into() });
        let state = TaskState::fold(&[added("Buy milk"), deleted]);
        assert!(rename_task(&state, &RenameTask { id: ID.into(), title: "Hacked".into() }).is_err());
    }

    #[test]
    fn events_round_trip_through_the_wire_shape() {
        let (ty, payload) = added("Buy milk").to_wire();
        assert_eq!(ty, "todo.task.task-added");
        assert_eq!(payload, serde_json::json!({ "id": ID, "title": "Buy milk" }));
        assert_eq!(TaskEvent::from_wire(&ty, &payload), Some(added("Buy milk")));
    }
}
