
# --- Kubernetes Configuration ---
K8S_NAMESPACE = ["default"]  # Namespaces where tests are done
KUBECONFIG_PATH = None 

ITEMS_TO_PARSE=["PXC"]
MAX_CR=5

API_SPECS={
    "PXC":{
        "CR_API_GROUP": "pxc.percona.com",
        "CR_API_VERSION": "v1",
        "CR_PLURAL_NAME": "perconaxtradbclusters",
        "CR_YAML_FILE": "resources/pxc-create.yaml", # Change to required file for custom resource
        "CR_BACKUP_YAML_FILE": "resources/pxc-backup.yaml",
        "CR_RESTORE_YAML_FILE": "resources/pxc-restore.yaml",
        "SECRETS_FILE": "resources/secrets.yaml",
        "UPDATE_OPERATIONS": ["pxc_flip_replicas", "pxc_flip_max_connections", "pxc_change_password",
                                "create_multiple_cr","delete_multiple_cr"]  
    }
}


TARGET_CR_KIND = "PerconaXtradbCluster"
TARGET_STATUS_FIELD = "status"
TARGET_STATUS_VALUE = "ready"

# --- Test Configuration ---
TEST_DURATION = 7200  # Total test duration in seconds (5 minutes default)
STARTUP_TIME = 120  # Initial startup time for clusters to load and get ready (in seconds)

# --- Random Operation Configuration ---
RANDOM_INTERVAL_MIN = 5  # Minimum seconds between random operation calls
RANDOM_INTERVAL_MAX = 20  # Maximum seconds between random operation calls

# --- Deletion Configuration ---
SAFE_MODE = True  # If True, only delete clusters in ready state. If False, delete regardless of state.

# --- Cluster Management Configuration ---
DEVIATION_PERCENTAGE = 10  # Percentage (0-100) of MAX_CR. Used to maintain cluster count bounds.
                           # Ensures clusters never go below MAX_CR * (1 - DEVIATION_PERCENTAGE/100) and never exceed MAX_CR.

# --- Secret Configuration ---
POPULATE_SECRET = True  # If True, create secrets for all clusters before creating CRs






