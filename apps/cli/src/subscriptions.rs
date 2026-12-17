use anyhow::{Result, bail, ensure};
use motemq_core::{
    ClientCommand,
    admin::{ListSubscriptionsRequest, RemoveSubscriptionRequest, SetSubscriptionRequest},
};

fn list(args: &[String]) -> Result<ListSubscriptionsRequest> {
    let mut request = ListSubscriptionsRequest::default();
    let (pairs, rest) = args.as_chunks::<2>();
    ensure!(rest.is_empty(), "each option needs a value");
    for [name, value] in pairs {
        match name.as_str() {
            "--client" => request.client_id.clone_from(value),
            "--filter" => request.filter.clone_from(value),
            "--group" => request.group.clone_from(value),
            "--qos" => request.qos = Some(value.parse()?),
            "--page" => request.page = value.parse()?,
            _ => bail!("expected --client, --filter, --group, --qos or --page"),
        }
    }
    Ok(request)
}

pub async fn run(args: &[String]) -> Result<()> {
    let command = match args {
        [op, rest @ ..] if op == "list" => ClientCommand::ListSubscriptions(list(rest)?),
        [op, id, version, filter, qos] if op == "set" => {
            ClientCommand::SetSubscription(SetSubscriptionRequest {
                client_id: id.clone(),
                subscription_version: version.clone(),
                filter: filter.clone(),
                qos: Some(qos.parse()?),
            })
        }
        [op, id, version, filter] if op == "remove" => {
            ClientCommand::RemoveSubscription(RemoveSubscriptionRequest {
                client_id: id.clone(),
                subscription_version: version.clone(),
                filter: filter.clone(),
            })
        }
        _ => bail!(
            "usage: motemqctl subscriptions list [--client ID] [--filter FILTER] [--group NAME] [--qos N] [--page N] | set CLIENT_ID VERSION FILTER QOS | remove CLIENT_ID VERSION FILTER"
        ),
    };
    let reply = mqtt_auth::control::request(&motemq_core::data_dir(), &command).await?;
    if !matches!(command, ClientCommand::ListSubscriptions(_)) {
        let outcome = reply["result"].as_str().unwrap_or("unknown");
        ensure!(
            matches!(outcome, "added" | "updated" | "removed" | "unchanged"),
            "subscription operation failed: {outcome}"
        );
    }
    println!("{}", serde_json::to_string_pretty(&reply)?);
    Ok(())
}
