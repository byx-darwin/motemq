use anyhow::{Result, ensure};
use motemq_core::{
    ClientCommand,
    admin::{GetClientRequest, KickClientRequest, ListClientsRequest},
};

pub async fn run(args: &[String]) -> Result<()> {
    let cmd = match args {
        [op, rest @ ..] if op == "list" && rest.len() <= 3 => {
            ClientCommand::ListClients(ListClientsRequest {
                status: rest.first().cloned().unwrap_or_default(),
                query: rest.get(1).cloned().unwrap_or_default(),
                page: rest.get(2).map(|s| s.parse()).transpose()?.unwrap_or(1),
                ..Default::default()
            })
        }
        [op, id] if op == "get" => ClientCommand::GetClient(GetClientRequest {
            client_id: id.clone(),
        }),
        [op, id, connection] if op == "kick" => ClientCommand::KickClient(KickClientRequest {
            client_id: id.clone(),
            connection_id: connection.clone(),
        }),
        _ => anyhow::bail!(
            "usage: motemqctl clients list [all|online|offline|slow [QUERY [PAGE]]] | get CLIENT_ID | kick CLIENT_ID CONNECTION_ID"
        ),
    };
    let result = mqtt_auth::control::request(&motemq_core::data_dir(), &cmd).await?;
    if matches!(cmd, ClientCommand::GetClient(_)) {
        ensure!(!result["client"].is_null(), "client not found");
    }
    if matches!(cmd, ClientCommand::KickClient(_)) {
        ensure!(
            result["requested"] == true,
            "connection changed or offline; refresh client details"
        );
    }
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}
