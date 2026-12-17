use anyhow::{Result, bail, ensure};
use motemq_core::{ClientCommand, admin};

pub async fn run(args: &[String]) -> Result<()> {
    let command = match args {
        [op, rest @ ..] if op == "list" && rest.len() <= 2 => {
            ClientCommand::ListRetained(admin::ListRetainedRequest {
                query: rest.first().cloned().unwrap_or_default(),
                page: rest.get(1).map(|n| n.parse()).transpose()?.unwrap_or(1),
            })
        }
        [op, topic] if op == "get" => ClientCommand::GetRetained(admin::GetRetainedRequest {
            topic: topic.clone(),
        }),
        [op, topic, version, qos, rest @ ..] if op == "publish" && rest.len() <= 1 => {
            use std::io::Read;
            let mut payload = Vec::new();
            std::io::stdin().take(65_537).read_to_end(&mut payload)?;
            ensure!(
                (1..=65_536).contains(&payload.len()),
                "supply non-empty binary stdin up to 65536 bytes"
            );
            ClientCommand::PublishRetained(admin::PublishRetainedRequest {
                topic: topic.clone(),
                expected_version: version.clone(),
                qos: Some(qos.parse()?),
                payload,
                expiry_seconds: rest.first().map(|ttl| ttl.parse()).transpose()?,
            })
        }
        [op, topic, version] if op == "delete" => {
            ClientCommand::DeleteRetained(admin::DeleteRetainedRequest {
                topic: topic.clone(),
                expected_version: version.clone(),
            })
        }
        _ => bail!(
            "usage: motemqctl retained list [QUERY [PAGE]] | get TOPIC | publish TOPIC new|VERSION QOS [TTL] < FILE | delete TOPIC VERSION"
        ),
    };
    let reply = mqtt_auth::control::request(&motemq_core::data_dir(), &command).await?;
    if matches!(command, ClientCommand::GetRetained(_)) {
        ensure!(!reply["message"].is_null(), "retained message not found");
    }
    if matches!(
        command,
        ClientCommand::PublishRetained(_) | ClientCommand::DeleteRetained(_)
    ) {
        let result = reply["result"].as_str().unwrap_or("unknown");
        ensure!(
            matches!(result, "created" | "replaced" | "deleted"),
            "retained change failed: {result}"
        );
    }
    println!("{}", serde_json::to_string_pretty(&reply)?);
    Ok(())
}
