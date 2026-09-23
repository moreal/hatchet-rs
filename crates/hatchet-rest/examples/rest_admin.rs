//! The REST client on its own: which tenant this is, what is registered and
//! connected, what ran in the last hour, and a cron created, found and
//! removed again.
//!
//! Needs an engine whose REST port is reachable — for the hatchet-lite in
//! `crates/hatchet-client/examples/README.md`, publish `-p 8888:8888` too:
//!
//!     HATCHET_CLIENT_TOKEN=… HATCHET_CLIENT_SERVER_URL=http://localhost:8888 \
//!         cargo run -p hatchet-rest --example rest_admin

use std::time::{Duration, SystemTime};

use hatchet_rest::{
    CronListQuery, RestClient, RunListQuery, TriggerOpts, WorkerListQuery, WorkflowListQuery,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let rest = RestClient::from_env()?;

    let tenant = rest.tenant().get().await?;
    println!("tenant: {} ({})", tenant.name, tenant.metadata.id);

    let workflows = rest
        .workflows()
        .list(WorkflowListQuery::new().limit(20))
        .await?;
    for workflow in &workflows.rows {
        println!("workflow: {}", workflow.name);
    }
    let workers = rest.workers().list(WorkerListQuery::new()).await?;
    for worker in &workers.rows {
        let status = worker.status.as_ref().map_or("?", |status| status.as_str());
        println!("worker: {} ({status})", worker.name);
    }
    let an_hour_ago = SystemTime::now() - Duration::from_secs(3600);
    let runs = rest
        .runs()
        .list(RunListQuery::new().since(an_hour_ago).limit(10))
        .await?;
    for run in &runs.rows {
        println!("run: {} {}", run.display_name, run.status);
    }

    // A cron needs a registered workflow: borrow the first one there is.
    // Registered names are already lowercased and namespaced, and applying
    // the rule again leaves them as they are.
    match workflows.rows.first() {
        Some(workflow) => {
            let cron = rest
                .crons()
                .create(
                    &workflow.name,
                    "rest-admin-example",
                    "0 0 1 1 *",
                    TriggerOpts::new(),
                )
                .await?;
            let listed = rest
                .crons()
                .list(CronListQuery::new().cron_name("rest-admin-example"))
                .await?;
            assert!(
                listed
                    .rows
                    .iter()
                    .any(|c| c.metadata.id == cron.metadata.id)
            );
            rest.crons().delete(&cron.metadata.id).await?;
            println!("cron {} created, listed and deleted", cron.metadata.id);
        }
        None => println!("no workflow registered; run a hatchet-client example first"),
    }
    println!("rest_admin done");
    Ok(())
}
