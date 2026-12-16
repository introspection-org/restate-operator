# Release Notes for Issue #195: Raise log replication as a cluster grows

## New Feature

### What Changed
Added `spec.cluster.logReplication` to the RestateCluster CRD: the log replication for new log
segments.

- With `spec.cluster.autoProvision`, it is passed to ProvisionCluster.
- On every reconcile the operator reads the live value into `status.observed.logReplication` and
  reports it on a new `LogReplicationSynced` condition. `Ready` does not depend on it, so a held
  change does not hold back RestateDeployments registering against the cluster.
- With the field set, the operator raises the live value to it through the cluster controller's
  SetClusterConfiguration. A CEL rule rejects a decrease between two set values; unsetting the
  field first passes it, so if the field ends up below the live value the operator leaves the live
  value alone and reports `LogReplicationDecrease`.
- With the field unset, the operator changes nothing and reports how the live value compares with
  the highest value the `2R-1` rule allows for the cluster's log-servers.

The operator raises log replication only when every StatefulSet pod is ready, every node reports
itself alive and every log-server ready, and there are at least `2 * logReplication - 1` log-server
nodes. On Restate v1.8.2 and later, every log-server must also be `read-write`. Until then the
condition reports `LogReplicationChangeBlocked` with the reason. A CEL rule also requires
`spec.compute.replicas` to be at least `2 * logReplication - 1`, which covers provisioning.

### Why This Matters
Provisioning set log replication once and nothing changed it afterwards, so a cluster scaled from
one node to three kept writing a single copy of each record. Restate needs only `logReplication`
writable log-servers, but it stores any log replication without checking; one the log-servers
cannot meet leaves logs sealed and refusing appends, even after the value is set back. The
`2R-1` margin is the cluster sizing Restate documents for staying available with
`logReplication - 1` nodes down.

### Impact on Users
- The operator now reaches each Restate node's port 5122 for every RestateCluster, to read log
  replication, and the generated `allow-metrics-access` NetworkPolicy allows it. Each cluster gains
  the `LogReplicationSynced` condition and `status.observed.logReplication`.
- Log replication changes only for clusters that set the field.
- Only node-scope replication is managed; a location-scoped live value (for example
  `{node: 3, zone: 2}`) is left alone and reported as `LogReplicationUnmanaged`.
- `status.observed.logReplication` is the value for new segments; earlier segments keep the
  replication they were written with until they are trimmed.

### Migration Guidance
To raise log replication after scaling a cluster to three nodes:

```yaml
spec:
  compute:
    replicas: 3
  cluster:
    logReplication: 2
```

### Related Issues
- Issue #195: Log replication stays at its provisioned value when a cluster grows
