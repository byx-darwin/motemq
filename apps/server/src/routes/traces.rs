use super::{Action, ClientCommand, Format, Request, Response, StatusCode as S, client_request};
use motemq_core::{TraceOperation, TraceReply};
use uuid::Uuid;

fn command(workspace: Uuid, operation: TraceOperation) -> ClientCommand {
    ClientCommand::Trace {
        workspace: workspace.to_string(),
        operation,
    }
}

// Session revocation must still work during a broker outage. Orphans expire in the broker.
pub(super) async fn purge(workspace: Uuid) {
    let _ = tokio::time::timeout(
        std::time::Duration::from_millis(300),
        client_request::<TraceReply>(command(workspace, TraceOperation::Purge)),
    )
    .await;
}

pub(super) async fn handle(
    format: Format,
    action: Action,
    request: &Request,
    workspace: Uuid,
) -> Response {
    let invalid = || format.error(S::BAD_REQUEST, "invalid trace request");
    let operation = if action == Action::ListTraces {
        let Some(query) = format.body(request) else {
            return invalid();
        };
        TraceOperation::List(query)
    } else {
        let Some(input) = format.body(request) else {
            return invalid();
        };
        TraceOperation::Change {
            input,
            new_id: Uuid::new_v4().to_string(),
        }
    };
    match client_request(command(workspace, operation)).await {
        Some(TraceReply::State(data)) => format.success(data),
        Some(TraceReply::Missing) => format.error(S::NOT_FOUND, "trace not found"),
        Some(TraceReply::Conflict) => format.error(S::CONFLICT, "trace name already used"),
        Some(TraceReply::Full) => format.error(S::TOO_MANY_REQUESTS, "trace task limit reached"),
        Some(TraceReply::Invalid) => invalid(),
        None => format.error(S::SERVICE_UNAVAILABLE, "trace control unavailable"),
    }
}
