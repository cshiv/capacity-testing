
# --- Kubernetes Configuration ---
K8S_NAMESPACE = ["default"]  # Namespaces where tests are done
KUBECONFIG_PATH = None

ITEMS_TO_PARSE = ["PSMDB"]
MAX_CR = 3

# If True and ITEMS_TO_PARSE has more than one entry, all configured operator
# tests are executed in parallel (one thread per item). If False, tests run
# sequentially in the order given by ITEMS_TO_PARSE.
RUN_PARALLEL = False


API_SPECS = {
    # ----------------------------------------------------------------------
    # Percona XtraDB Cluster (PXC)
    # ----------------------------------------------------------------------
    "PXC": {
        "CR_API_GROUP": "pxc.percona.com",
        "CR_API_VERSION": "v1",
        "CR_KIND": "PerconaXtraDBCluster",
        "CR_PLURAL_NAME": "perconaxtradbclusters",
        "CR_BACKUP_PLURAL_NAME": "perconaxtradbclusterbackups",
        "CR_RESTORE_PLURAL_NAME": "perconaxtradbclusterrestores",
        # Field name in backup spec that references the cluster
        "CR_BACKUP_CLUSTER_FIELD": "pxcCluster",
        # Field name in restore spec that references the cluster
        "CR_RESTORE_CLUSTER_FIELD": "pxcCluster",
        # status.state value of a completed backup
        "BACKUP_SUCCESS_STATE": "Succeeded",
        # Field in restore spec that names the backup to restore from
        "RESTORE_BACKUP_NAME_FIELD": "backupName",
        "CR_YAML_FILE": "resources/pxc-create.yaml",
        "CR_BACKUP_YAML_FILE": "resources/pxc-backup.yaml",
        "CR_RESTORE_YAML_FILE": "resources/pxc-restore.yaml",
        "SECRETS_FILE": "resources/secrets.yaml",
        # PXC needs a pre-created user secret before clusters come up
        "POPULATE_SECRET": True,
        # Keys inside the cluster secret whose passwords should be rotated
        "PASSWORD_KEYS": ["root", "operator", "xtrabackup"],
        "UPDATE_OPERATIONS": [
            "pxc_flip_replicas",
            "pxc_flip_max_connections",
            "pxc_change_password",
            "pxc_change_grace_period",
            "create_multiple_cr",
            "delete_multiple_cr",
        ],
    },

    # ----------------------------------------------------------------------
    # Percona Server for MongoDB (PSMDB)
    # ----------------------------------------------------------------------
    "PSMDB": {
        "CR_API_GROUP": "psmdb.percona.com",
        "CR_API_VERSION": "v1",
        "CR_KIND": "PerconaServerMongoDB",
        "CR_PLURAL_NAME": "perconaservermongodbs",
        "CR_BACKUP_PLURAL_NAME": "perconaservermongodbbackups",
        "CR_RESTORE_PLURAL_NAME": "perconaservermongodbrestores",
        "CR_BACKUP_CLUSTER_FIELD": "clusterName",
        "CR_RESTORE_CLUSTER_FIELD": "clusterName",
        # PSMDB reports a completed backup as "ready", not "Succeeded"
        "BACKUP_SUCCESS_STATE": "ready",
        "RESTORE_BACKUP_NAME_FIELD": "backupName",
        "CR_YAML_FILE": "resources/psmdb-create.yaml",
        "CR_BACKUP_YAML_FILE": "resources/psmdb-backup.yaml",
        "CR_RESTORE_YAML_FILE": "resources/psmdb-restore.yaml",
        "SECRETS_FILE": "resources/psmdb-secrets.yaml",
        # PSMDB needs a pre-created user secret before clusters come up
        "POPULATE_SECRET": True,
        "PASSWORD_KEYS": [
            "MONGODB_DATABASE_ADMIN_PASSWORD",
            "MONGODB_BACKUP_PASSWORD",
            "MONGODB_USER_ADMIN_PASSWORD",
            "MONGODB_CLUSTER_ADMIN_PASSWORD",
            "MONGODB_CLUSTER_MONITOR_PASSWORD",
        ],
        "UPDATE_OPERATIONS": [
            "psmdb_flip_replicas",
            "psmdb_change_password",
            "create_multiple_cr",
            "delete_multiple_cr",
        ],
    },

    # ----------------------------------------------------------------------
    # Percona PostgreSQL Operator v2 (PG)
    # ----------------------------------------------------------------------
    "PG": {
        "CR_API_GROUP": "pgv2.percona.com",
        "CR_API_VERSION": "v2",
        "CR_KIND": "PerconaPGCluster",
        "CR_PLURAL_NAME": "perconapgclusters",
        "CR_BACKUP_PLURAL_NAME": "perconapgbackups",
        "CR_RESTORE_PLURAL_NAME": "perconapgrestores",
        "CR_BACKUP_CLUSTER_FIELD": "pgCluster",
        "CR_RESTORE_CLUSTER_FIELD": "pgCluster",
        "BACKUP_SUCCESS_STATE": "Succeeded",
        # PerconaPGRestore has no backupName field: it restores from the
        # repo given by spec.repoName in pg-restore.yaml (latest backup there).
        "RESTORE_BACKUP_NAME_FIELD": None,
        "CR_YAML_FILE": "resources/pg-create.yaml",
        "CR_BACKUP_YAML_FILE": "resources/pg-backup.yaml",
        "CR_RESTORE_YAML_FILE": "resources/pg-restore.yaml",
        # The PG operator auto-creates user secrets named
        #   <clusterName>-pguser-<userName>
        # so we do NOT pre-create any user secret here. pg_change_password
        # rotates the password in that operator-managed secret.
        # Backup-repo / pgbackrest secrets are also operator-managed.
        "POPULATE_SECRET": False,
        "UPDATE_OPERATIONS": [
            "pg_flip_replicas",
            "pg_change_password",
            "create_multiple_cr",
            "delete_multiple_cr",
        ],
    },
}


# --- Test Configuration ---
TEST_DURATION = 7200  # Total test duration in seconds (per cr_type)
STARTUP_TIME = 180    # Initial startup time for clusters to load and get ready

# --- Random Operation Configuration ---
RANDOM_INTERVAL_MIN = 5   # Minimum seconds between random operation calls
RANDOM_INTERVAL_MAX = 20  # Maximum seconds between random operation calls

# --- Deletion Configuration ---
SAFE_MODE = True  # If True, only delete clusters in ready state. If False, delete regardless of state.

# --- Cluster Management Configuration ---
DEVIATION_PERCENTAGE = 10  # Percentage (0-100) of MAX_CR. Used to maintain cluster count bounds.
                           # Ensures clusters never go below MAX_CR * (1 - DEVIATION_PERCENTAGE/100)
                           # and never exceed MAX_CR.

# --- Secret Configuration ---
# Global master switch. When True, each operator's per-type "POPULATE_SECRET"
# flag in API_SPECS is honoured (default True for PXC / PSMDB, False for PG).
# Set this to False to skip pre-creating user secrets for every operator type.
POPULATE_SECRET = True
