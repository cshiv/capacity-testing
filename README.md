## Capacity testing of Percona Kubernetes Operators

This program drives capacity / load testing for the Percona Kubernetes operators.
It supports any combination of:

- **PXC**   – Percona XtraDB Cluster
- **PSMDB** – Percona Server for MongoDB
- **PG**    – Percona PostgreSQL Operator (v2)

You pick which operators to exercise via the `ITEMS_TO_PARSE` list in `constants.py`.

How it works for each selected operator:

1. Create the configured number of clusters (`MAX_CR`).
2. After `STARTUP_TIME` seconds, run randomly-selected operations at random
   intervals (configurable via `RANDOM_INTERVAL_MIN` / `RANDOM_INTERVAL_MAX`)
   for `TEST_DURATION` seconds.
3. Operations include:
   - `backup`  – create a backup (only when cluster is in ready state)
   - `restore` – create a restore (only when a Succeeded backup exists)
   - Operator-specific updates listed in `API_SPECS[<type>]["UPDATE_OPERATIONS"]`
   - `create_multiple_cr` / `delete_multiple_cr` – bulk shape changes that
     keep the cluster count between `MAX_CR * (1 - DEVIATION_PERCENTAGE/100)`
     and `MAX_CR`.
4. After `TEST_DURATION` (or if the run fails or is interrupted), restores,
   backups, clusters and the secrets of the run's clusters (users secrets,
   and PSMDB encryption keys) are cleaned up.
   Note: restores and backups are deleted for *every* item in the configured
   namespaces, not only the ones this run created.

The whole point is to trigger lots of reconcile cycles in the operator and
observe behaviour under load.

### Per-operator update operations

| Operator | Update operations |
|----------|------------------|
| PXC      | `pxc_flip_replicas`, `pxc_flip_max_connections`, `pxc_change_password`, `pxc_change_grace_period`, `create_multiple_cr`, `delete_multiple_cr` |
| PSMDB    | `psmdb_flip_replicas`, `psmdb_change_password`, `create_multiple_cr`, `delete_multiple_cr` |
| PG       | `pg_flip_replicas`, `pg_change_password`, `create_multiple_cr`, `delete_multiple_cr` |

You can prune any of these per-operator by editing the `UPDATE_OPERATIONS`
list inside `API_SPECS` in `constants.py`.

## How to run

1. Install the relevant CRDs and operator(s) you want to test. Optionally
   tune `MAX_CONCURRENT_RECONCILES` on the operator(s).
2. Configure `constants.py`:
   - Set `ITEMS_TO_PARSE` to any non-empty subset of `["PXC", "PSMDB", "PG"]`.
   - Set `MAX_CR`, `TEST_DURATION`, `STARTUP_TIME`, etc.
   - Set `RUN_PARALLEL = True` if you want the configured operators to be
     exercised at the same time (one thread per operator). Default is sequential.
3. Update the YAML files in `resources/` so they match your environment
   (image versions, storage, S3 / azure backup secrets, PMM, …):
   - PXC:   `pxc-create.yaml`, `pxc-backup.yaml`, `pxc-restore.yaml`, `secrets.yaml`
   - PSMDB: `psmdb-create.yaml`, `psmdb-backup.yaml`, `psmdb-restore.yaml`, `psmdb-secrets.yaml`
   - PG:    `pg-create.yaml`, `pg-backup.yaml`, `pg-restore.yaml`
     (No `pg-secrets.yaml` is created or required. The PG operator
     auto-creates a user secret named `<clusterName>-pguser-<userName>`;
     `pg_change_password` rotates the `password` key in that secret and
     clears `verifier` so the operator regenerates it. pgbackrest /
     backup-repo secrets are also operator-managed.)
4. Make sure the Kubernetes cluster is reachable, either via the default
   kubeconfig or by passing `--kubeconfig <path>` to `main.py`.
5. Run:

   ```bash
   python main.py
   # or
   python main.py --kubeconfig /path/to/kubeconfig
   ```

### Cleanup only

Use `--mode cleanup` to remove what an earlier run left behind (for example
after a crash or a `kill -9`), without creating anything:

```bash
python main.py --mode cleanup        # lists what it will delete and asks y/N
python main.py --mode cleanup --yes  # no prompt (for scripts / CI)
```

For each operator in `ITEMS_TO_PARSE` it looks in `K8S_NAMESPACE` and deletes:

- clusters named the way this program names them (`pxc-<n>`, `psmdb-<n>`,
  `pg-<n>`); other clusters in the namespace are left alone
- the matching `<cluster>-secrets` users secrets (PXC / PSMDB) and
  `<cluster>-mongodb-encryption-key` secrets (PSMDB)
- **all** backups and restores of that operator in those namespaces

`--mode run` is the default and behaves as before.

### Examples of `ITEMS_TO_PARSE`

```python
ITEMS_TO_PARSE = ["PXC"]                    # Only PXC
ITEMS_TO_PARSE = ["PSMDB"]                  # Only PSMDB
ITEMS_TO_PARSE = ["PG"]                     # Only PG
ITEMS_TO_PARSE = ["PXC", "PSMDB"]           # Two operators (sequentially or parallel)
ITEMS_TO_PARSE = ["PXC", "PSMDB", "PG"]     # All three
```

## How to analyze results

Useful operator metrics to capture:

1. Reconcile errors and requeue count
2. Reconcile time
3. Workqueue depth
4. Number of clusters in `Initializing` / `Error` state

Anomalies in any of these are usually the most interesting signal.

## Things to add for testing

1. Add an actual dataset (today the databases are empty). Explore the easiest
   way to seed 100GB / 200GB / 500GB / 1TB without making cluster start-up
   prohibitively slow.
