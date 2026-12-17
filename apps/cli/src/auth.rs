use anyhow::{Result, bail};
use mqtt_auth::{Action, Command, Credential, Rule, control};
use rustls_pki_types::{CertificateDer, pem::PemObject};
use std::{
    io::{self, BufRead, IsTerminal, Read},
    path::PathBuf,
};
use zeroize::Zeroizing;

fn credential(scram: bool) -> Result<Credential> {
    let mut password = Zeroizing::new(Vec::new());
    if io::stdin().is_terminal() {
        *password = rpassword::prompt_password("MQTT password: ")?.into_bytes();
    } else {
        io::stdin()
            .lock()
            .take(259)
            .read_until(b'\n', &mut password)?;
        if password.last() == Some(&b'\n') {
            password.pop();
            if password.last() == Some(&b'\r') {
                password.pop();
            }
        }
    }
    if scram {
        Credential::new_scram(&password)
    } else {
        Credential::new(&password)
    }
}

fn rule(value: &str) -> Result<Rule> {
    let mut parts = value.splitn(3, ':');
    let allow = match parts.next() {
        Some("allow") => true,
        Some("deny") => false,
        _ => bail!("expected allow or deny"),
    };
    let action = match parts.next() {
        Some("pub") => Action::Pub,
        Some("sub") => Action::Sub,
        _ => bail!("expected pub or sub"),
    };
    Ok(Rule {
        allow,
        action,
        filter: parts.next().unwrap_or_default().into(),
    })
}

pub async fn run(args: &[String]) -> Result<()> {
    let command = match args {
        [op] if op == "list" => Command::List,
        [op, name, rest @ ..]
            if matches!(op.as_str(), "add" | "passwd")
                && (rest.is_empty() || rest == ["--scram"]) =>
        {
            let credential = credential(!rest.is_empty())?;
            if op == "add" {
                Command::Add(name.clone(), credential)
            } else {
                Command::Password(name.clone(), credential)
            }
        }
        [op, name, path] if op == "bind-cert" => {
            let mut certs = CertificateDer::pem_file_iter(path)?;
            let cert = certs
                .next()
                .ok_or_else(|| anyhow::anyhow!("expected a PEM client certificate"))??;
            anyhow::ensure!(
                certs.next().is_none(),
                "supply only the client leaf certificate"
            );
            webpki::EndEntityCert::try_from(&cert)
                .map_err(|_| anyhow::anyhow!("invalid client certificate"))?;
            Command::BindCert(name.clone(), mqtt_auth::fingerprint(cert.as_ref()))
        }
        [op, name, pin] if op == "unbind-cert" => {
            Command::UnbindCert(name.clone(), pin.to_ascii_lowercase())
        }
        [op, name] if op == "enable" || op == "disable" => {
            Command::Enabled(name.clone(), op == "enable")
        }
        [op, id] if op == "ban" || op == "unban" => Command::Ban(id.clone(), op == "ban"),
        [op, name, rules @ ..] if op == "acl" && !rules.is_empty() => {
            let rules = if rules == ["--clear"] {
                vec![]
            } else {
                rules.iter().map(|r| rule(r)).collect::<Result<Vec<_>>>()?
            };
            Command::Acl(name.clone(), rules)
        }
        _ => bail!(
            "usage: motemqctl auth list | add|passwd USER [--scram] | enable|disable USER | bind-cert USER CERT.pem | unbind-cert USER SHA256 | ban|unban CLIENT_ID | acl USER (allow|deny):(pub|sub):FILTER ... | acl USER --clear"
        ),
    };
    let root = std::env::var_os("MOTEMQ_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| ".local/broker".into());
    let response = control::request(&root, &command).await?;
    println!("{}", serde_json::to_string_pretty(&response)?);
    Ok(())
}
