# Release Notes for Issue #195: Raise log replication as a cluster grows

## New Feature

### What Changed
Added `spec.cluster.logReplication` to the RestateCluster CRD: the number of nodes each log record
is copied to.

- With `autoProvision`, it is passed to ProvisionCluster. On a running cluster the operator raises
  or lowers the live value to it once every node is alive, every log-server ready (and
  `read-write` from Restate v1.8.2), and there are at least `2 * logReplication - 1` log-servers.
  `spec.compute.replicas` must be at least `2 * logReplication - 1`, and one update cannot lower
  both. The field overrides a value set with `restatectl`.
- On every cluster, the operator reads the live value into
  `status.observed.logReplication` on each reconcile that finds every pod ready. Restate then
  moves each log to the new value separately.
- Lowering applies to new segments only, so it does not make a node safe to remove; see the README
  for the shrink order.

### Why This Matters
A cluster scaled from one node to three kept writing one copy of each record. Restate stores any
log replication unchecked, and one the log-servers cannot meet leaves logs sealed; `2R-1` is the
sizing Restate documents for staying available with `logReplication - 1` nodes down.

### Impact on Users
- The operator now reaches each Restate node's port 5122 on every cluster, which the generated
  network policies allow; before, only with `autoProvision`.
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
