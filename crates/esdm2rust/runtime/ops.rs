//! M16 `app`, the repair CLI `ops` (1002 section 13): the same commands, JSON and exit codes in
//! every generator. It works on the stores only; the running worker picks a lifted halt up itself.

use std::future::Future;

use futures::future::BoxFuture;
use serde_json::{Value, json};

use crate::app::{EXIT_USAGE, heartbeat_file};
use crate::failure::Failure;
use crate::registry::{self, Refused, Registry};

/// A heartbeat older than this means the worker no longer runs its feeds.
pub const ALIVE_WITHIN: chrono::TimeDelta = chrono::TimeDelta::seconds(30);

const USAGE: &str = "usage: ops status [--alive]
       ops retry <subscription>
       ops skip <subscription> <eventId>
       ops retry-instance <pm> <instance>
       ops skip-instance <pm> <instance> <commandId>";

/// Runs one `ops` command; prints exactly one JSON document and returns the exit code.
pub async fn main<F>(args: &[String], connect: impl FnOnce() -> F, verify: Option<BoxFuture<'static, Result<Value, Failure>>>) -> u8
where
    F: Future<Output = Result<Registry, String>>,
{
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    if args == ["status", "--alive"] {
        return ops_alive();
    }
    let chained = verify.is_some();
    if let (["verify"], Some(verify)) = (args.as_slice(), verify) {
        return ops_verify(verify.await);
    }
    let known = matches!(args.as_slice(), ["status"] | ["retry", _] | ["skip", _, _] | ["retry-instance", _, _] | ["skip-instance", _, _, _]);
    if !known {
        eprintln!("{USAGE}{}", if chained { "\n       ops verify" } else { "" });
        return EXIT_USAGE;
    }
    let registry = match connect().await {
        Ok(registry) => registry,
        Err(error) => return answer(Err(Refused::store(error))),
    };
    match args.as_slice() {
        ["status"] => ops_status(&registry).await,
        ["retry", subscription] => answer(ops_retry(&registry, subscription).await),
        ["skip", subscription, event] => answer(ops_skip(&registry, subscription, event).await),
        ["retry-instance", pm, instance] => answer(ops_retry_instance(&registry, pm, instance).await),
        ["skip-instance", pm, instance, command] => answer(ops_skip_instance(&registry, pm, instance, command).await),
        _ => unreachable!("the arguments were matched above"),
    }
}

fn answer(result: Result<Value, Refused>) -> u8 {
    match result {
        Ok(body) => {
            println!("{body}");
            0
        }
        Err(refused) => {
            println!("{}", refused.body());
            refused.exit()
        }
    }
}

/// `ops status --alive`: reads the heartbeat only, so a store outage never restarts the worker.
fn ops_alive() -> u8 {
    let beat = std::fs::read_to_string(heartbeat_file()).ok().and_then(|t| chrono::DateTime::parse_from_rfc3339(t.trim()).ok());
    let alive = beat.is_some_and(|b| chrono::Utc::now().signed_duration_since(b) < ALIVE_WITHIN);
    println!("{}", json!({ "alive": alive, "beat": beat.map(|b| b.to_rfc3339()) }));
    u8::from(!alive)
}

/// M16 `ops_status`: exit 0 when nothing is halted or degraded, 1 otherwise, 3 on a store error.
pub async fn ops_status(registry: &Registry) -> u8 {
    let silent = async { registry.silent_worker().await.map_err(Failure::from) };
    let (rows, processes, silent) = match tokio::try_join!(registry.all(), registry.halted_processes(None), silent) {
        Ok(all) => all,
        Err(failure) => return answer(Err(failure.into())),
    };
    let (subscriptions, halted, degraded) = (registry::statuses(&rows), registry::halted(&rows), registry::degraded(&rows, chrono::Utc::now()));
    let state = if !halted.is_empty() {
        "HALTED"
    } else if !degraded.is_empty() {
        "DEGRADED"
    } else {
        "OK"
    };
    let worker = if silent.is_some() { "DEGRADED" } else { "OK" };
    let degraded: Vec<Value> = silent.into_iter().chain(degraded).collect();
    let clean = halted.is_empty() && processes.is_empty() && degraded.is_empty();
    println!(
        "{}",
        json!({
            "status": { "subscriptions": state, "processes": if processes.is_empty() { "OK" } else { "HALTED" }, "worker": worker },
            "subscriptions": subscriptions,
            "haltedSubscriptions": halted,
            "haltedProcesses": processes,
            "degraded": degraded,
        })
    );
    u8::from(!clean)
}

/// M16 `ops_verify`: the event log's hash chain, exit 1 when it is broken.
fn ops_verify(chain: Result<Value, Failure>) -> u8 {
    let broken = chain.as_ref().is_ok_and(|chain| chain["intact"] != true);
    answer(chain.map_err(Refused::from)).max(u8::from(broken))
}

/// M16 `ops_retry`.
pub async fn ops_retry(registry: &Registry, subscription: &str) -> Result<Value, Refused> {
    registry.retry(subscription).await
}

/// M16 `ops_skip`.
pub async fn ops_skip(registry: &Registry, subscription: &str, event: &str) -> Result<Value, Refused> {
    registry.skip(subscription, event).await
}

/// M16 `ops_retry_instance`.
pub async fn ops_retry_instance(registry: &Registry, pm: &str, instance: &str) -> Result<Value, Refused> {
    crate::process::retry_instance(registry.db(), &registry.process(pm)?, instance).await
}

/// M16 `ops_skip_instance`.
pub async fn ops_skip_instance(registry: &Registry, pm: &str, instance: &str, command: &str) -> Result<Value, Refused> {
    crate::process::skip_instance(registry.db(), &registry.process(pm)?, instance, command).await
}
