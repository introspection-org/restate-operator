# Release Notes for Issue #195: Reconcile log replication on a running cluster

## New Feature

### What Changed
Added `spec.cluster.logReplication` to the RestateCluster CRD: the number of nodes each log record
is copied to.

- With `autoProvision`, it is passed to ProvisionCluster. On a running cluster the operator raises or lowers the
  live value to it once every node is alive, every log-server ready (and `read-write` from Restate
  v1.8.2), and there are at least `2 * logReplication - 1` log-servers. `spec.compute.replicas`
  must be at least `2 * logReplication - 1`.
- On each reconcile that finds every pod ready, the operator reads the live value into
  `status.observed.logReplication` and reports it on a new `LogReplicationSynced` condition. With
  the field set, the condition turns `True` only once every log's current segment has the new
  value; earlier segments keep theirs until trimmed. `Ready` does not depend on it.
- With the field unset, the operator changes nothing and compares the live value with the highest
  the `2R-1` rule allows.

### Why This Matters
A cluster scaled from one node to three kept writing one copy of each record. Restate stores any
log replication unchecked, and one the log-servers cannot meet leaves logs sealed; `2R-1` is the
sizing Restate documents for staying available with `logReplication - 1` nodes down.

Lowering applies to new segments only, so it does not make a node safe to remove; see the README
for the shrink order.

### Impact on Users
- The operator now reaches each Restate node's port 5122, which the generated network policies
  allow. Each cluster gains the condition and `status.observed.logReplication`.
- Log replication changes only for clusters that set the field, and only node-scope values
  (`{node: N}`) are managed.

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
