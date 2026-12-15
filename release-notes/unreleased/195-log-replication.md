# Release Notes for Issue #195: Reconcile log replication on a running cluster

## New Feature

### What Changed
Added `spec.cluster.logReplication` to the RestateCluster CRD: the number of nodes each log record
is replicated to.

- With `spec.cluster.autoProvision`, it is passed to ProvisionCluster.
- On a running cluster, the operator reads the live value into `status.observed.logReplication` on
  each reconcile and, when the spec differs, changes it through the cluster controller's
  SetClusterConfiguration, raising or lowering it.

The operator changes log replication only when every StatefulSet pod is ready, every node reports
itself alive and every log-server ready, all nodes run the same Restate version, and there are at
least `2 * logReplication - 1` log-server nodes. On Restate v1.8.2 and later, every log-server must
also be `read-write`. Until then the `Ready` condition reports `LogReplicationChangeBlocked` with the
reason.

### Why This Matters
Provisioning fixed log replication once, so a cluster scaled from one node to three kept writing a
single copy of each record. Restate stores any log replication it is given without checking that
enough log-servers can take it; one it cannot meet leaves logs sealed and refusing appends, which
is why the operator checks the nodes first.

Lowering log replication applies to records written afterwards; records already written keep their
copies, and every node holding them is still needed to read them. Lowering it therefore does not
make it safe to scale the StatefulSet down.

### Impact on Users
- Existing deployments: no impact unless the field is set.
- When the field is set, the operator also opens the node port (5122) to itself in the
  `allow-metrics-access` NetworkPolicy, as it does for `autoProvision`.
- Only node-scope replication is managed; if the live value has a location scope (for example
  `{node: 3, zone: 2}`), the operator leaves it alone and reports `LogReplicationUnmanaged`.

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
