use tracing::info;

// The generated cluster_ctrl code refers to its sibling package as super::node_ctl_svc
use super::provisioning::{node_channel, node_ctl_svc, node_endpoint};
use node_ctl_svc::{
    IdentResponse, LogServerStatus, NodeStatus, ReplicationProperty,
    node_ctl_svc_client::NodeCtlSvcClient,
};

mod cluster_ctrl {
    tonic::include_proto!("restate.cluster_ctrl");
}

use cluster_ctrl::{
    GetClusterConfigurationRequest, SetClusterConfigurationRequest,
    cluster_ctrl_svc_client::ClusterCtrlSvcClient,
};

async fn connect_node(endpoint: &str) -> Result<tonic::transport::Channel, String> {
    node_channel(endpoint)
        .map_err(|e| e.to_string())?
        .connect()
        .await
        .map_err(|e| e.to_string())
}

pub const LOG_REPLICATION_SYNCED_CONDITION: &str = "LogReplicationSynced";

const CHANGE_BLOCKED: &str = "LogReplicationChangeBlocked";
const CHANGE_FAILED: &str = "LogReplicationChangeFailed";
const LOG_SERVER_ROLE: &str = "log-server";
const READ_WRITE: &str = "read-write";

/// What a pass read and decided, for `status.observed.logReplication` and the
/// `LogReplicationSynced` condition. It never touches `Ready`, so a held change does not stop the
/// cluster serving or RestateDeployments registering against it.
pub struct LogReplicationOutcome {
    /// The live log replication, the default for new log segments; None if it could not be read
    /// or is not a node count.
    pub observed: Option<i32>,
    /// "True", "False" or "Unknown"
    pub status: &'static str,
    pub reason: &'static str,
    pub message: String,
}

impl LogReplicationOutcome {
    fn new(
        observed: Option<i32>,
        status: &'static str,
        reason: &'static str,
        message: String,
    ) -> Self {
        Self {
            observed,
            status,
            reason,
            message,
        }
    }

    /// A change is waiting on the nodes or failed to apply, so check again sooner than the default
    /// requeue.
    pub fn held(&self) -> bool {
        self.reason == CHANGE_BLOCKED || self.reason == CHANGE_FAILED
    }

    fn blocked(observed: Option<i32>, message: String) -> Self {
        Self::new(observed, "False", CHANGE_BLOCKED, message)
    }
}

/// Reads the cluster's log replication on every pass. With `desired` set, changes it to `desired`
/// when that is safe; with it unset, reports how the live value compares with the highest value
/// the 2R-1 rule allows for the cluster's log-servers, and changes nothing. Call only once every
/// pod of the StatefulSet is ready.
///
/// Restate needs only R writable log-servers to take a replication of R. The operator holds a
/// change to at least 2R-1 log-servers, every one alive, ready, and read-write where the server
/// reports it (from v1.8.2), so the logs keep R copies with R-1 nodes down. The check matters
/// because SetClusterConfiguration stores any replication without checking it can be met: once
/// stored, each log's tail segment is sealed and a new one is created with the new replication,
/// and if too few log-servers are writable the new segment cannot be created and the log stays
/// sealed, refusing appends, even after the value is set back.
pub async fn reconcile_log_replication(
    namespace: &str,
    cluster_dns: &str,
    replicas: i32,
    desired: Option<i32>,
) -> LogReplicationOutcome {
    let unknown = |message: String| {
        LogReplicationOutcome::new(None, "Unknown", "LogReplicationUnreadable", message)
    };

    let endpoint = node_endpoint(namespace, cluster_dns, 0);
    let mut cluster_ctrl = match connect_node(&endpoint).await {
        Ok(channel) => ClusterCtrlSvcClient::new(channel),
        Err(e) => return unknown(format!("{endpoint}: {e}")),
    };
    let mut config = match cluster_ctrl
        .get_cluster_configuration(GetClusterConfigurationRequest {})
        .await
    {
        Ok(response) => match response.into_inner().cluster_configuration {
            Some(config) => config,
            None => return unknown("no cluster configuration".into()),
        },
        Err(status) => return unknown(status.to_string()),
    };
    let Some(provider) = config.bifrost_provider.as_mut() else {
        return unknown("no Bifrost provider configured".into());
    };
    let live = provider
        .replication_property
        .as_ref()
        .map(|r| r.replication_property.as_str())
        .unwrap_or_default();
    let Some(current) = node_replication(live) else {
        return LogReplicationOutcome::new(
            None,
            "False",
            "LogReplicationUnmanaged",
            format!(
                "Live log replication '{live}' of provider '{}' is not a node count; the operator manages only node-scope replication",
                provider.provider
            ),
        );
    };
    let observed = Some(current);

    if desired == Some(current) {
        return LogReplicationOutcome::new(
            observed,
            "True",
            "LogReplicationSynced",
            format!("Log replication is {current}"),
        );
    }
    if let Some(desired) = desired
        && desired < current
    {
        return LogReplicationOutcome::new(
            observed,
            "False",
            "LogReplicationDecrease",
            format!(
                "spec.cluster.logReplication {desired} is below the live log replication {current}; the operator only raises it"
            ),
        );
    }

    // The nodes answer independently, so ask them all at once; the lowest ordinal's error is reported
    let answers = futures::future::join_all((0..replicas).map(|i| async move {
        let endpoint = node_endpoint(namespace, cluster_dns, i);
        let ident = match connect_node(&endpoint).await {
            Ok(channel) => NodeCtlSvcClient::new(channel).get_ident(()).await,
            Err(e) => Err(tonic::Status::unavailable(e)),
        };
        ident
            .map(tonic::Response::into_inner)
            .map_err(|status| format!("GetIdent on {endpoint}: {status}"))
    }))
    .await;
    let idents = match answers.into_iter().collect::<Result<Vec<_>, _>>() {
        Ok(idents) => idents,
        Err(message) if desired.is_some() => {
            return LogReplicationOutcome::blocked(observed, message);
        }
        Err(message) => {
            return LogReplicationOutcome::new(
                observed,
                "Unknown",
                "LogReplicationUnreadable",
                message,
            );
        }
    };

    let Some(desired) = desired else {
        return compare_with_safe_maximum(&idents, current);
    };

    if let Err(reason) = check_change_safe(&idents, desired) {
        return LogReplicationOutcome::blocked(observed, reason);
    }

    provider.replication_property = Some(ReplicationProperty {
        replication_property: desired.to_string(),
    });
    // Unset leaves partition replication unchanged; sending back the value read would pin it.
    config.partition_replication = None;
    if let Err(status) = cluster_ctrl
        .set_cluster_configuration(SetClusterConfigurationRequest {
            cluster_configuration: Some(config),
        })
        .await
    {
        return LogReplicationOutcome::new(observed, "False", CHANGE_FAILED, status.to_string());
    }
    info!(from = current, to = desired, "Raised log replication");
    LogReplicationOutcome::new(
        Some(desired),
        "True",
        "LogReplicationSynced",
        format!("Log replication is {desired}"),
    )
}

/// With spec.cluster.logReplication unset, reports how the live value compares with the highest
/// value the 2R-1 rule allows for the cluster's log-servers.
fn compare_with_safe_maximum(idents: &[IdentResponse], current: i32) -> LogReplicationOutcome {
    let log_servers = idents
        .iter()
        .filter(|i| i.roles.iter().any(|r| r == LOG_SERVER_ROLE))
        .count() as i32;
    let maximum = (log_servers + 1) / 2;
    let message = format!(
        "Log replication is {current}; {log_servers} log-servers allow up to {maximum} under the 2R-1 rule"
    );
    let (status, reason) = match current.cmp(&maximum) {
        std::cmp::Ordering::Equal => ("True", "LogReplicationAtSafeMaximum"),
        std::cmp::Ordering::Less => ("False", "LogReplicationBelowSafeMaximum"),
        std::cmp::Ordering::Greater => ("False", "LogReplicationAboveSafeMaximum"),
    };
    LogReplicationOutcome::new(Some(current), status, reason, message)
}

/// Returns why changing log replication to `desired` is unsafe, given every node's GetIdent.
fn check_change_safe(idents: &[IdentResponse], desired: i32) -> Result<(), String> {
    let mut log_servers = 0;
    for (i, ident) in idents.iter().enumerate() {
        if ident.status() != NodeStatus::Alive {
            return Err(format!("restate-{i} is {:?}", ident.status()));
        }
        if !ident.roles.iter().any(|r| r == LOG_SERVER_ROLE) {
            continue;
        }
        if ident.log_server_status() != LogServerStatus::Ready {
            return Err(format!(
                "log-server restate-{i} is {:?}",
                ident.log_server_status()
            ));
        }
        // storage_state is reported from v1.8.2, which also reports restate_version
        if !ident.restate_version.is_empty() && ident.storage_state.as_deref() != Some(READ_WRITE) {
            return Err(format!(
                "log-server restate-{i} storage state is {:?}, not {READ_WRITE}",
                ident.storage_state
            ));
        }
        log_servers += 1;
    }
    let needed = 2 * desired - 1;
    if log_servers < needed {
        return Err(format!(
            "{log_servers} log-servers; log replication {desired} needs at least {needed}"
        ));
    }
    Ok(())
}

/// Parses a replication property as Restate prints it, e.g. `{node: 2}`, into its node count.
/// Returns None if it has another scope, such as `{node: 3, zone: 2}`.
fn node_replication(property: &str) -> Option<i32> {
    property
        .strip_prefix('{')?
        .strip_suffix('}')?
        .strip_prefix("node:")?
        .trim()
        .parse()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(version: &str, log_server: bool, storage_state: Option<&str>) -> IdentResponse {
        IdentResponse {
            status: NodeStatus::Alive.into(),
            roles: if log_server {
                vec!["admin".into(), LOG_SERVER_ROLE.into()]
            } else {
                vec!["admin".into()]
            },
            log_server_status: LogServerStatus::Ready.into(),
            restate_version: version.into(),
            storage_state: storage_state.map(Into::into),
        }
    }

    #[test]
    fn node_replication_reads_node_scope_only() {
        assert_eq!(node_replication("{node: 2}"), Some(2));
        assert_eq!(node_replication("{node: 3, zone: 2}"), None);
        assert_eq!(node_replication("{zone: 2}"), None);
        assert_eq!(node_replication(""), None);
    }

    #[test]
    fn change_needs_2r_minus_1_log_servers() {
        let three = vec![node("1.8.2", true, Some(READ_WRITE)); 3];
        assert!(check_change_safe(&three, 2).is_ok());
        assert!(
            check_change_safe(&three, 3)
                .unwrap_err()
                .contains("needs at least 5")
        );

        // nodes without the log-server role don't count
        let mut mixed = three.clone();
        mixed[2] = node("1.8.2", false, None);
        assert!(
            check_change_safe(&mixed, 2)
                .unwrap_err()
                .contains("2 log-servers")
        );
    }

    #[test]
    fn change_needs_every_log_server_read_write_where_reported() {
        let mut nodes = vec![node("1.8.2", true, Some(READ_WRITE)); 3];
        nodes[1].storage_state = Some("read-only".into());
        assert!(
            check_change_safe(&nodes, 2)
                .unwrap_err()
                .contains("read-only")
        );
        nodes[1].storage_state = None;
        assert!(check_change_safe(&nodes, 2).is_err());
    }

    #[test]
    fn older_servers_fall_back_to_readiness() {
        let mut nodes = vec![node("", true, None); 3];
        assert!(check_change_safe(&nodes, 2).is_ok());
        nodes[0].log_server_status = LogServerStatus::StartingUp.into();
        assert!(
            check_change_safe(&nodes, 2)
                .unwrap_err()
                .contains("StartingUp")
        );
        nodes[0].log_server_status = LogServerStatus::Ready.into();
        nodes[2].status = NodeStatus::StartingUp.into();
        assert!(
            check_change_safe(&nodes, 2)
                .unwrap_err()
                .contains("restate-2")
        );
    }

    #[test]
    fn unset_field_compares_with_the_2r_minus_1_maximum() {
        let three = vec![node("", true, None); 3];
        let below = compare_with_safe_maximum(&three, 1);
        assert_eq!(
            (below.status, below.reason),
            ("False", "LogReplicationBelowSafeMaximum")
        );
        let at = compare_with_safe_maximum(&three, 2);
        assert_eq!(
            (at.status, at.reason),
            ("True", "LogReplicationAtSafeMaximum")
        );
        let above = compare_with_safe_maximum(&three, 3);
        assert_eq!(
            (above.status, above.reason),
            ("False", "LogReplicationAboveSafeMaximum")
        );
        assert_eq!(above.observed, Some(3));
    }
}
