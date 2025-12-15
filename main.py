import constants
import k8s
from kubernetes import client
from kubernetes.client.rest import ApiException
import time
import random
import argparse


def run_tests(api_instance,cr_type):

    deployer={}
    print("Starting the Capacity testing for the following item:", cr_type, flush=True)
    deployer[cr_type] = k8s.Deployer(api_instance,cr_type)
    # deployer[cr_type].create_single_cr()
    deployer[cr_type].create_all_crs()
    # deployer[cr_type].delete_single_cr("pxc-1","default")
    
    # Wait for clusters to start up and get ready
    print(f"Waiting {constants.STARTUP_TIME} seconds for clusters to start up and get ready...", flush=True)
    time.sleep(constants.STARTUP_TIME)
    
    # Run backup, restore, and update operations tests for the specified duration
    print(f"Starting backup, restore, and update operations tests for {constants.TEST_DURATION} seconds...", flush=True)
    update_operations = constants.API_SPECS[cr_type].get("UPDATE_OPERATIONS", [])
    print(f"Configured update operations: {update_operations}", flush=True)
    start_time = time.time()
    end_time = start_time + constants.TEST_DURATION
    
    # Build list of all available operations
    available_operations = ["backup", "restore"]
    # available_operations = []
    available_operations.extend(update_operations)
    print(f"Available operations: {available_operations}", flush=True)
    
    # Unified operation runner - finds ready cluster once, then randomly selects operation
    while time.time() < end_time:
        # Find a ready cluster (single check for all operations)
        ready_cluster = deployer[cr_type]._find_ready_cluster()
        
        if ready_cluster is None:
            # No ready clusters available, wait a random time before retrying
            wait_time = random.uniform(constants.RANDOM_INTERVAL_MIN, constants.RANDOM_INTERVAL_MAX)
            remaining_time = end_time - time.time()
            if remaining_time <= 0:
                break
            wait_time = min(wait_time, remaining_time)
            wait_time = int(wait_time)
            print(f"No ready clusters available. Retrying in {wait_time} seconds...", flush=True)
            time.sleep(wait_time)
            continue
        
        # Randomly select which operation to run
        operation_type = random.choice(available_operations)
        result = None
        operation_label = ""
        
        try:
            if operation_type == "backup":
                operation_label = "Backup"
                result = deployer[cr_type].create_backup(ready_cluster)
            elif operation_type == "restore":
                operation_label = "Restore"
                result = deployer[cr_type].create_restore(ready_cluster)
            elif operation_type in update_operations:
                operation_label = f"Update Operation ({operation_type})"
                if hasattr(deployer[cr_type], operation_type):
                    operation_method = getattr(deployer[cr_type], operation_type)
                    result = operation_method(ready_cluster)
                else:
                    print(f"WARNING: Method '{operation_type}' not found in Deployer class", flush=True)
                    continue
            
            # Unified result checking for all operations
            # For backup/restore: None = failure, truthy = success
            # For update operations: None = success (no exception), False = failure, truthy = success
            if operation_type in update_operations:
                # Update operations: None or truthy = success, False = failure
                if result is False:
                    print(f"[{operation_label}] Operation failed for cluster '{ready_cluster.name}'. Will retry...", flush=True)
                else:
                    print(f"[{operation_label}] Successfully executed on cluster '{ready_cluster.name}'", flush=True)
            else:
                # Backup/Restore: None = failure, truthy = success
                if result is None:
                    if operation_type == "restore":
                        print(f"[Restore] No succeeded backup found for cluster '{ready_cluster.name}'. Will retry...", flush=True)
                    else:
                        print(f"[Backup] Operation failed for cluster '{ready_cluster.name}'. Will retry...", flush=True)
                else:
                    print(f"[{operation_label}] Successfully executed on cluster '{ready_cluster.name}'", flush=True)
        except Exception as e:
            print(f"ERROR: [{operation_label}] Error executing on cluster '{ready_cluster.name}': {e}", flush=True)
        
        # Wait random time before next operation
        wait_time = random.uniform(constants.RANDOM_INTERVAL_MIN, constants.RANDOM_INTERVAL_MAX)
        remaining_time = end_time - time.time()
        if remaining_time <= 0:
            break
        wait_time = min(wait_time, remaining_time)
        wait_time = int(wait_time)
        if wait_time > 0:
            print(f"Next operation will be executed in {wait_time} seconds...", flush=True)
            time.sleep(wait_time)
    
    print(f"Tests completed, total duration = {constants.TEST_DURATION} seconds", flush=True)
    
    # Cleanup: Delete resources in order (restores -> backups -> clusters)
    print("\n🧹 Starting cleanup process...", flush=True)
    
    # 1. Delete all restores
    print("\nDeleting all restores...", flush=True)
    deployer[cr_type].delete_all_restores()
    
    # 2. Delete all backups
    print("\nDeleting all backups...", flush=True)
    deployer[cr_type].delete_all_backups()
    
    # 3. Delete all PXC clusters
    print("\nDeleting all PXC clusters...", flush=True)
    deployer[cr_type].delete_all_crs()
    
    print("\n✅ Cleanup completed!", flush=True)
    # Run the tests for X minutes
    # Start Tests for Resource Update

    # Start Tests for Backup and Restore

    # Start Tests for Bulk Deletion

def main(): 
    # Parse command-line arguments
    parser = argparse.ArgumentParser(description='Capacity testing for Kubernetes resources')
    parser.add_argument('--kubeconfig', type=str, help='Path to kubeconfig file (optional)')
    args = parser.parse_args()
    
    print("Starting the Capacity testing for the following items:", constants.ITEMS_TO_PARSE, flush=True)

    # Validate DEVIATION_PERCENTAGE is between 0 and 100
    if not (0 <= constants.DEVIATION_PERCENTAGE <= 100):
        print(f"ERROR: DEVIATION_PERCENTAGE must be between 0 and 100. Current value: {constants.DEVIATION_PERCENTAGE}", flush=True)
        return

# For testing - > 100GB, 500GB , 1TB
    try:
        k8s_client = k8s.load_kube_config(kubeconfig_path=args.kubeconfig)
        api_instance = client.CustomObjectsApi(k8s_client)
    except Exception as e:
        print(f"ERROR: Failed to load kubeconfig/Create API: {e}", flush=True)
        print(f"ERROR: {e}", flush=True)

    for cr_type in constants.ITEMS_TO_PARSE: 
        run_tests(api_instance,cr_type)

if __name__ == "__main__":
    main()
    