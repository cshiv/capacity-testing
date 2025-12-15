# k8s_real.py

import os
import random
import string
import threading
import time
import yaml
from datetime import datetime

import constants
from constants import *
from concurrent.futures import ThreadPoolExecutor, as_completed
from kubernetes import config, client
from kubernetes.client import V1Secret
from kubernetes.client.exceptions import ApiException

api = None

class CustomResource:
    """Represents a cr and maintains state and provides live status fetching."""

    def __init__(self, name, namespace, api_instance,cr_type):
        self.name = name
        self.namespace = namespace
        self.api_instance = api_instance
        self.cr_type = cr_type

    def status(self):
        """Fetch live status of the custom resource from the Kubernetes API."""
        try:
            obj = self.api_instance.get_namespaced_custom_object(
                name=self.name,
                namespace=self.namespace,
                group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
            )
            # Extract "state" from "status" if it exists, handling all edge cases
            # Handles: missing status, status is None, status is not a dict,
            #          missing state key, state is None, state is empty string
            status_obj = obj.get("status")
            if not isinstance(status_obj, dict):
                return "Unknown"
            
            # Check if "state" key exists in the dict
            if "state" not in status_obj:
                return "Unknown"
            
            state = status_obj.get("state")
            # Return state if it's not None and not empty string, otherwise "Unknown"
            if state is None or state == "":
                return "Unknown"
            
            return state
        except ApiException as e:
            if e.status == 404:
                return "NotFound"
            raise e


class Deployer:
    """
    Deploys and tracks multiple Custom  resources.
    """

    def __init__(self, api_instance,cr_type):
        self.api_instance = api_instance
        self.cr_type = cr_type
        self.cr_objects = []  # list of Custom Resource objects
        self._cr_objects_lock = threading.Lock()  # Lock to protect cr_objects list from concurrent modifications

        # Some useful state info
        self.created_count = 0
        self.deleted_count = 0
        self.failed_count = 0
        self.deployment_id =0
        # Per-cluster locks: allows concurrent operations on different clusters, serializes operations on the same cluster
        self._cluster_locks = {}  # Dictionary to store per-cluster locks: {(name, namespace): Lock}
        self._cluster_locks_lock = threading.Lock()  # Lock to protect the _cluster_locks dictionary itself from concurrent modifications

    def read_yaml_file(self,file):

        # yaml_file = constants.API_SPECS[self.cr_type]["CR_YAML_FILE"]
        yaml_file = file
        try:
            if not os.path.exists(yaml_file):
                raise FileNotFoundError(f"YAML file not found: {yaml_file}")
            with open(yaml_file, "r") as f:
                resource = yaml.safe_load(f)
            if not resource or "metadata" not in resource:
                raise ValueError(f"Invalid or empty YAML file: {yaml_file}")

            return resource  
        except (FileNotFoundError, yaml.YAMLError,) as e:            
            print(f"ERROR: Failed to parse '{yaml_file}': {e}", flush=True)
            return None

    def create_secrets(self):
        """Create secrets for all clusters that will be created.
        Creates secrets with names <cluster-name>-secrets for each cluster.
        Creates secrets in all namespaces since CRs are randomly assigned to namespaces.
        
        Returns:
            int: Number of secrets actually created
        """
        if not constants.POPULATE_SECRET:
            print("ℹ️  POPULATE_SECRET is False, skipping secret creation", flush=True)
            return 0
        
        print(f"🔐 Creating secrets for {constants.MAX_CR} clusters...", flush=True)
        
        # Read the secrets YAML file as template
        secrets_file = constants.API_SPECS[self.cr_type]["SECRETS_FILE"]
        secret_resource = self.read_yaml_file(secrets_file)
        if secret_resource is None:
            print(f"ERROR: Failed to read secrets YAML file: {secrets_file}", flush=True)
            return 0
        
        # Create CoreV1Api instance for secret operations
        core_v1_api = client.CoreV1Api()
        
        created_count = 0
        
        # Iterate MAX_CR times to create secrets for each cluster
        for i in range(1, constants.MAX_CR + 1):
            cluster_name = self.cr_type.lower() + '-' + str(i)
            secret_name = f"{cluster_name}-secrets"
            
            # Update the secret name in the resource template
            secret_resource['metadata']['name'] = secret_name
            
            # Create secret in all namespaces since CRs are randomly assigned
            for namespace in constants.K8S_NAMESPACE:
                try:
                    # Create the secret
                    metadata = client.V1ObjectMeta(
                        name=secret_name,
                        namespace=namespace
                    )
                    
                    # Extract stringData from the YAML
                    string_data = secret_resource.get('stringData', {})
                    
                    secret = V1Secret(
                        api_version=secret_resource.get('apiVersion', 'v1'),
                        kind=secret_resource.get('kind', 'Secret'),
                        metadata=metadata,
                        type=secret_resource.get('type', 'Opaque'),
                        string_data=string_data
                    )
                    
                    core_v1_api.create_namespaced_secret(
                        namespace=namespace,
                        body=secret
                    )
                    print(f"✅ Created secret '{secret_name}' in namespace '{namespace}'", flush=True)
                    created_count += 1
                    
                except ApiException as e:
                    if e.status == 409:
                        # Secret already exists, which is fine
                        print(f"⚠️  Secret '{secret_name}' already exists in namespace '{namespace}'", flush=True)
                        created_count += 1
                    else:
                        print(f"ERROR: Failed to create secret '{secret_name}' in namespace '{namespace}': {e.reason}", flush=True)
                except Exception as e:
                    print(f"ERROR: Unexpected error creating secret '{secret_name}' in namespace '{namespace}': {e}", flush=True)
        
        print(f"✅ Created {created_count} secret(s) total.", flush=True)
        return created_count

    def create_single_cr(self):
        """Create a single CR resource from a YAML file."""
        try:
            # Read the YAML file
            yaml_file = constants.API_SPECS[self.cr_type]["CR_YAML_FILE"]
            resource = self.read_yaml_file(yaml_file)
            if resource is None:
                self.failed_count += 1
                print(f"ERROR: Failed to read YAML file: {yaml_file}", flush=True)
                return None
            
            # Note: deployment_id increment may have race conditions in concurrent scenarios, but this is acceptable
            # as it only affects the deployment count which is not relevant.
            self.deployment_id += 1
            current_id = self.deployment_id
            name = self.cr_type.lower() + '-' + str(current_id)
            resource['metadata']['name'] = name
            namespace = constants.K8S_NAMESPACE[random.randint(0, len(constants.K8S_NAMESPACE) - 1)]

            self.api_instance.create_namespaced_custom_object(
                namespace=namespace,
                group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                body=resource,
            )
            # Create object reference for tracking
            cr_obj = CustomResource(name, namespace, self.api_instance, self.cr_type)
            with self._cr_objects_lock:
                self.cr_objects.append(cr_obj)
            self.created_count += 1
            print(f"Created '{self.cr_type}' :'{name}' in namespace '{namespace}'", flush=True)
            return cr_obj  # return the created object

        except (ApiException, Exception) as e:
            self.failed_count += 1
            print(f"ERROR: Failed to create Custom Resource: {e}", flush=True)
            return None
    
    def delete_single_cr(self,name,namespace):
        """ Delete a single Cluster and remove it from cr_objects"""
        try:
            self.api_instance.delete_namespaced_custom_object(
                name=name,
                namespace=namespace,
                group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                body=client.V1DeleteOptions(),
            )
            print(f"Deleted '{self.cr_type}' Cluster:'{name}' in namespace '{namespace}'", flush=True)
            # Remove from cr_objects after successful deletion
            self._remove_from_cr_objects(name, namespace)
        except ApiException as e:
            if e.status == 404:
                print(f"ERROR: Custom Resource {self.cr_type} : {name} not found in {namespace}.", flush=True)
                # Still try to remove from cr_objects if it exists (cluster was already deleted)
                self._remove_from_cr_objects(name, namespace)
            else:
                print(f"ERROR: Failed to delete {self.cr_type} : {name} in {namespace}: {e.reason}", flush=True)            

    def _get_backup_status(self, backup_name, namespace):
        """Get the status/state of a backup resource."""
        try:
            backup_plural = "perconaxtradbclusterbackups"
            backup_obj = self.api_instance.get_namespaced_custom_object(
                name=backup_name,
                namespace=namespace,
                group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                plural=backup_plural,
            )
            # Extract "state" from "status" if it exists, handling all edge cases
            status_obj = backup_obj.get("status")
            if not isinstance(status_obj, dict):
                return "Unknown"
            
            if "state" not in status_obj:
                return "Unknown"
            
            state = status_obj.get("state")
            if state is None or state == "":
                return "Unknown"
            
            return state
        except ApiException as e:
            if e.status == 404:
                return "NotFound"
            raise e

    def _find_succeeded_backup(self, cr_name, namespace):
        """Find a backup with 'Succeeded' state for the given cluster."""
        try:
            backup_plural = "perconaxtradbclusterbackups"
            backups = self.api_instance.list_namespaced_custom_object(
                namespace=namespace,
                group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                plural=backup_plural,
            )
            
            items = backups.get("items", [])
            for backup in items:
                # Check if backup belongs to this cluster
                spec = backup.get("spec", {})
                if spec.get("pxcCluster") == cr_name:
                    backup_name = backup.get("metadata", {}).get("name")
                    if backup_name:
                        # Check backup status
                        status = self._get_backup_status(backup_name, namespace)
                        if status == "Succeeded":
                            return backup_name
            return None
        except ApiException as e:
            print(f"ERROR: Failed to list backups: {e.reason}", flush=True)
            return None

    def create_backup(self, cr_obj=None):
        """Create a backup for a Custom Resource that is in 'ready' status.
        If cr_obj is provided, uses that cluster; otherwise finds a random ready cluster."""
        # If no cluster provided, find a ready one (without lock to allow parallel scanning)
        if cr_obj is None:
            cr_obj = self._find_ready_cluster()
            if cr_obj is None:
                return None
        
        cr_name = cr_obj.name
        cluster_id = (cr_name, cr_obj.namespace)
        
        # Acquire per-cluster lock to prevent concurrent operations on this specific cluster
        cluster_lock = self._get_cluster_lock(cluster_id)
        with cluster_lock:
            # Read the backup YAML file
            yaml_file = constants.API_SPECS[self.cr_type]["CR_BACKUP_YAML_FILE"]
            backup_resource = self.read_yaml_file(yaml_file)
            if backup_resource is None:
                print(f"ERROR: Failed to read backup YAML file: {yaml_file}", flush=True)
                return None
            
            # Generate unique backup name with timestamp
            timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
            backup_name = f"{cr_name}-backup-{timestamp}"
            
            # Replace the name in metadata and pxcCluster in spec
            backup_resource['metadata']['name'] = backup_name
            if 'spec' in backup_resource and 'pxcCluster' in backup_resource['spec']:
                backup_resource['spec']['pxcCluster'] = cr_name
            
            try:
                # Create the backup using the same API group/version as the main CR
                # Backup plural name follows Kubernetes convention: perconaxtradbclusterbackups
                backup_plural = "perconaxtradbclusterbackups"
                self.api_instance.create_namespaced_custom_object(
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=backup_plural,
                    body=backup_resource,
                )
                print(f"✅ Created backup '{backup_name}' for '{self.cr_type}' '{cr_name}' in namespace '{cr_obj.namespace}'", flush=True)
                return backup_resource
            except ApiException as e:
                print(f"❌ Failed to create backup '{backup_name}' for '{cr_name}': {e.reason}", flush=True)
                return None

    def create_restore(self, cr_obj=None):
        """Create a restore for a Custom Resource that is in 'ready' status.
        Restore can only be performed if there's a backup of the same cluster with state 'Succeeded'.
        If cr_obj is provided, uses that cluster; otherwise finds a random ready cluster."""
        # If no cluster provided, find a ready one (without lock to allow parallel scanning)
        if cr_obj is None:
            cr_obj = self._find_ready_cluster()
            if cr_obj is None:
                return None
        
        cr_name = cr_obj.name
        cluster_id = (cr_name, cr_obj.namespace)
        
        # Acquire per-cluster lock to prevent concurrent operations on this specific cluster
        cluster_lock = self._get_cluster_lock(cluster_id)
        with cluster_lock:
            # Find a succeeded backup for this cluster
            backup_name = self._find_succeeded_backup(cr_name, cr_obj.namespace)
            if backup_name is None:
                print(f"❌ No backup with 'Succeeded' state found for cluster '{cr_name}' in namespace '{cr_obj.namespace}'", flush=True)
                return None
            
            # Read the restore YAML file
            yaml_file = constants.API_SPECS[self.cr_type]["CR_RESTORE_YAML_FILE"]
            restore_resource = self.read_yaml_file(yaml_file)
            if restore_resource is None:
                print(f"❌ Failed to read restore YAML file: {yaml_file}", flush=True)
                return None
            
            # Generate unique restore name with timestamp
            timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
            restore_name = f"{cr_name}-restore-{timestamp}"
            
            # Replace the name in metadata, pxcCluster and backupName in spec
            restore_resource['metadata']['name'] = restore_name
            if 'spec' in restore_resource:
                if 'pxcCluster' in restore_resource['spec']:
                    restore_resource['spec']['pxcCluster'] = cr_name
                if 'backupName' in restore_resource['spec']:
                    restore_resource['spec']['backupName'] = backup_name
            
            try:
                # Create the restore using the same API group/version as the main CR
                # Restore plural name follows Kubernetes convention: perconaxtradbclusterrestores
                restore_plural = "perconaxtradbclusterrestores"
                self.api_instance.create_namespaced_custom_object(
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=restore_plural,
                    body=restore_resource,
                )
                print(f"✅ Created restore '{restore_name}' for '{self.cr_type}' '{cr_name}' using backup '{backup_name}' in namespace '{cr_obj.namespace}'", flush=True)
                return restore_resource
            except ApiException as e:
                print(f"❌ Failed to create restore '{restore_name}' for '{cr_name}': {e.reason}", flush=True)
                return None

    def delete_all_restores(self):
        """Delete all restore resources in all configured namespaces."""
        restore_plural = "perconaxtradbclusterrestores"
        deleted_count = 0
        
        for namespace in constants.K8S_NAMESPACE:
            try:
                restores = self.api_instance.list_namespaced_custom_object(
                    namespace=namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=restore_plural,
                )
                items = restores.get("items", [])
                
                if items:
                    print(f"🗑️  Found {len(items)} restore(s) in namespace '{namespace}'", flush=True)
                    with ThreadPoolExecutor(len(items)) as executor:
                        futures = []
                        for restore in items:
                            restore_name = restore.get("metadata", {}).get("name")
                            if restore_name:
                                futures.append(executor.submit(
                                    self._delete_single_restore, restore_name, namespace
                                ))
                        for future in as_completed(futures):
                            if future.result():
                                deleted_count += 1
            except ApiException as e:
                if e.status != 404:
                    print(f"❌ Failed to list restores in namespace '{namespace}': {e.reason}", flush=True)
        
        print(f"✅ Deleted {deleted_count} restore(s) total", flush=True)
        return deleted_count

    def _delete_single_restore(self, restore_name, namespace):
        """Delete a single restore resource."""
        try:
            restore_plural = "perconaxtradbclusterrestores"
            self.api_instance.delete_namespaced_custom_object(
                name=restore_name,
                namespace=namespace,
                group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                plural=restore_plural,
                body=client.V1DeleteOptions(),
            )
            print(f"✅ Deleted restore '{restore_name}' in namespace '{namespace}'", flush=True)
            return True
        except ApiException as e:
            if e.status == 404:
                print(f"⚠️  Restore '{restore_name}' not found in namespace '{namespace}'", flush=True)
            else:
                print(f"❌ Failed to delete restore '{restore_name}' in namespace '{namespace}': {e.reason}", flush=True)
            return False

    def delete_all_backups(self):
        """Delete all backup resources in all configured namespaces."""
        backup_plural = "perconaxtradbclusterbackups"
        deleted_count = 0
        
        for namespace in constants.K8S_NAMESPACE:
            try:
                backups = self.api_instance.list_namespaced_custom_object(
                    namespace=namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=backup_plural,
                )
                items = backups.get("items", [])
                
                if items:
                    print(f"🗑️  Found {len(items)} backup(s) in namespace '{namespace}'", flush=True)
                    with ThreadPoolExecutor(len(items)) as executor:
                        futures = []
                        for backup in items:
                            backup_name = backup.get("metadata", {}).get("name")
                            if backup_name:
                                futures.append(executor.submit(
                                    self._delete_single_backup, backup_name, namespace
                                ))
                        for future in as_completed(futures):
                            if future.result():
                                deleted_count += 1
            except ApiException as e:
                if e.status != 404:
                    print(f"❌ Failed to list backups in namespace '{namespace}': {e.reason}", flush=True)
        
        print(f"✅ Deleted {deleted_count} backup(s) total", flush=True)
        return deleted_count

    def _delete_single_backup(self, backup_name, namespace):
        """Delete a single backup resource."""
        try:
            backup_plural = "perconaxtradbclusterbackups"
            self.api_instance.delete_namespaced_custom_object(
                name=backup_name,
                namespace=namespace,
                group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                plural=backup_plural,
                body=client.V1DeleteOptions(),
            )
            print(f"✅ Deleted backup '{backup_name}' in namespace '{namespace}'", flush=True)
            return True
        except ApiException as e:
            if e.status == 404:
                print(f"⚠️  Backup '{backup_name}' not found in namespace '{namespace}'", flush=True)
            else:
                print(f"❌ Failed to delete backup '{backup_name}' in namespace '{namespace}': {e.reason}", flush=True)
            return False

    def create_all_crs(self):
        """Create all custom resources (typically invoked at the start).
        Creates MAX_CR clusters to reach the target cluster count.
        Uses parallel threads for fast creation.
        If POPULATE_SECRET is True, creates secrets first and waits for completion.
        
        Returns:
            int: Number of CRs actually created
        """
        # Create secrets first if POPULATE_SECRET is enabled
        if constants.POPULATE_SECRET:
            print("🔐 Creating secrets before creating CRs...", flush=True)
            self.create_secrets()
            print("✅ Secret creation completed, waiting 30 seconds before proceeding with CR creation...", flush=True)
            time.sleep(30)
            print("✅ Wait completed, proceeding with CR creation...", flush=True)

        created_count = 0
        
        # Use ThreadPoolExecutor to create clusters in parallel
        with ThreadPoolExecutor(constants.MAX_CR) as executor:
            # Each thread will read the YAML file independently in create_single_cr
            futures = [executor.submit(self.create_single_cr) for i in range(constants.MAX_CR)]
            for future in as_completed(futures):
                result = future.result()
                if result is not None:
                    created_count += 1
        
        print(f"✅ Created {created_count} cluster(s) out of {constants.MAX_CR} requested.", flush=True)
        return created_count

    def delete_all_crs(self):
        """ Delete all the resources created"""
        count=len(self.cr_objects)
        with ThreadPoolExecutor(count) as executor:
            futures = [executor.submit(self.delete_single_cr,item.name,item.namespace) for item in self.cr_objects]
            for future in as_completed(futures):
                _ = future.result()

    def _remove_from_cr_objects(self, name, namespace):
        """Thread-safe removal of a cluster from cr_objects by name and namespace."""
        cluster_id = (name, namespace)
        with self._cr_objects_lock:
            # Find and remove the matching cluster object
            self.cr_objects = [obj for obj in self.cr_objects 
                             if (obj.name, obj.namespace) != cluster_id]

    def _get_cluster_lock(self, cluster_id):
        """Get or create a lock for a specific cluster."""
        with self._cluster_locks_lock:
            if cluster_id not in self._cluster_locks:
                self._cluster_locks[cluster_id] = threading.Lock()
            return self._cluster_locks[cluster_id]
    
    def _cleanup_cluster_lock(self, cluster_id):
        """Remove the lock for a cluster after deletion."""
        with self._cluster_locks_lock:
            self._cluster_locks.pop(cluster_id, None)

    def delete_multiple_cr(self, cr_obj=None):
        """Delete CRs based on DEVIATION_PERCENTAGE.
        Calculates deletion count as DEVIATION_PERCENTAGE% of MAX_CR, but ensures total clusters never goes below MAX_CR * (1 - DEVIATION_PERCENTAGE/100).
        If calculated count exceeds maximum deletable, uses maximum deletable instead.
        If SAFE_MODE is True, only deletes clusters in ready state.
        If SAFE_MODE is False, deletes clusters regardless of state.
        Uses per-cluster locks to prevent concurrent operations on the same cluster.
        
        Args:
            cr_obj: Optional cluster object (ignored, kept for compatibility with update operations interface)
        
        Returns:
            int: Number of CRs actually deleted
        """
        # Print total clusters before deletion
        total_clusters_before = len(self.cr_objects)
        safe_mode_status = "ON" if constants.SAFE_MODE else "OFF"
        print(f"📊 Total clusters present before deletion: {total_clusters_before} (SAFE_MODE: {safe_mode_status})", flush=True)
        
        if total_clusters_before == 0:
            print(f"⚠️  No clusters available to delete.", flush=True)
            return 0
        
        # Calculate minimum allowed clusters based on DEVIATION_PERCENTAGE (percentage)
        threshold = int(constants.MAX_CR * (1 - constants.DEVIATION_PERCENTAGE / 100))
        max_deletable = total_clusters_before - threshold
        
        if max_deletable <= 0:
            print(f"⚠️  Cannot delete clusters. Current count ({total_clusters_before}) is at or below minimum threshold ({threshold}).", flush=True)
            return 0
        
        # Calculate desired deletion count based on DEVIATION_PERCENTAGE of MAX_CR
        desired_delete_count = int(constants.MAX_CR * constants.DEVIATION_PERCENTAGE / 100)
        
        # Use the minimum of desired count and maximum deletable (if desired exceeds max, use max)
        actual_delete_count = min(desired_delete_count, max_deletable)
        
        # Generate random count between 0 and actual_delete_count (inclusive)
        random_delete_count = random.randint(0, actual_delete_count)

        print(f"📊 Trying to delete {random_delete_count} clusters)", flush=True)
        
        deleted_count = 0
        deleted_crs = set()  # Track which CRs we've already deleted to avoid duplicates. Deletion of cluster takes time, so we need to avoid deleting the same cluster multiple times.
        
        # Iterate through cr_objects, checking on the fly without building a separate list
        # Stop when we've deleted random_delete_count clusters or processed all available clusters
        for cluster_obj in self.cr_objects:
            # Stop if we've deleted enough clusters
            if deleted_count >= random_delete_count:
                break
            
            cluster_id = (cluster_obj.name, cluster_obj.namespace)
            
            # Skip if already deleted
            if cluster_id in deleted_crs:
                continue
            
            # In SAFE_MODE, only process ready clusters
            if constants.SAFE_MODE:
                status = cluster_obj.status()
                if status != "ready":
                    continue  # Skip non-ready clusters
            
            # Acquire per-cluster lock ONLY when we're about to delete this specific cluster
            cluster_lock = self._get_cluster_lock(cluster_id)
            with cluster_lock:
                # Double-check the cluster hasn't been deleted by another thread
                if cluster_id in deleted_crs:
                    continue
                
                # Verify cluster is still in the expected state (if SAFE_MODE is on) after acquiring lock
                if constants.SAFE_MODE:
                    status = cluster_obj.status()
                    if status != "ready":
                        continue  # Skip if no longer ready
                
                # Delete the cluster
                try:
                    status = cluster_obj.status()
                    self.delete_single_cr(cluster_obj.name, cluster_obj.namespace)
                    # Note: delete_single_cr now handles removal from cr_objects
                    deleted_crs.add(cluster_id)
                    deleted_count += 1
                    self.deleted_count += 1
                    print(f"✅ Deleted cluster '{cluster_obj.name}' (status: {status})", flush=True)
                except Exception as e:
                    print(f"❌ Error deleting cluster '{cluster_obj.name}': {e}", flush=True)
                finally:
                    # Clean up the lock for this cluster
                    self._cleanup_cluster_lock(cluster_id)
        
        # Print total clusters after deletion
        total_clusters_after = len(self.cr_objects)
        print(f"📊 Total clusters present after deletion: {total_clusters_after} (minimum threshold: {threshold})", flush=True)
        print(f"✅ Deleted {deleted_count} cluster(s) out of {random_delete_count} requested (randomly selected from 0 to {actual_delete_count}).", flush=True)
        return deleted_count


    def create_multiple_cr(self, cr_obj=None):
        """Create CRs based on DEVIATION_PERCENTAGE.
        Calculates creation count as DEVIATION_PERCENTAGE% of MAX_CR, but ensures total clusters never exceeds MAX_CR.
        If calculated count exceeds maximum creatable, uses maximum creatable instead.
        
        Args:
            cr_obj: Optional cluster object (ignored, kept for compatibility with update operations interface)
        
        Returns:
            int: Number of CRs actually created
        """
        # Print total clusters before creation
        total_clusters_before = len(self.cr_objects)
        print(f"📊 Total clusters present before creation: {total_clusters_before} (MAX_CR: {constants.MAX_CR})", flush=True)
        
        # Calculate maximum allowed clusters and how many can be created
        max_allowed_clusters = constants.MAX_CR
        max_creatable = max_allowed_clusters - total_clusters_before
        
        if max_creatable <= 0:
            print(f"⚠️  Cannot create clusters. Current count ({total_clusters_before}) is at or above maximum limit ({max_allowed_clusters}).", flush=True)
            return 0
        
        # Calculate desired creation count based on DEVIATION_PERCENTAGE of MAX_CR
        desired_create_count = int(constants.MAX_CR * constants.DEVIATION_PERCENTAGE / 100)
        
        # Use the minimum of desired count and maximum creatable (if desired exceeds max, use max)
        actual_create_count = min(desired_create_count, max_creatable)
        
        # Generate random count between 0 and actual_create_count (inclusive)
        random_create_count = random.randint(0, actual_create_count)
        print(f"📊 Trying to create {random_create_count} clusters)", flush=True)
        
        created_count = 0
        
        with ThreadPoolExecutor(random_create_count) as executor:
            # Each thread will read the YAML file independently in create_single_cr
            futures = [executor.submit(self.create_single_cr) for i in range(random_create_count)]
            for future in as_completed(futures):
                result = future.result()
                if result is not None:
                    created_count += 1
        
        # Print total clusters after creation
        total_clusters_after = len(self.cr_objects)
        print(f"📊 Total clusters present after creation: {total_clusters_after} (MAX_CR: {max_allowed_clusters})", flush=True)
        print(f"✅ Created {created_count} cluster(s) out of {random_create_count} requested (randomly selected from 0 to {actual_create_count}).", flush=True)
        return created_count

    def get_random_cr(self):
        """Return a random PXCResource object (O(1) time)."""
        if not self.cr_objects:
            print("⚠️ No Custom Resource objects available.", flush=True)
            return None
        return random.choice(self.cr_objects)

    def _find_ready_cluster(self):
        """Find a randomly selected Custom Resource that is in 'ready' status."""
        if not self.cr_objects:
            return None
        
        # Randomly check CRs until we find one that's ready
        # Limit attempts to the number of available CRs
        max_attempts = len(self.cr_objects)
        checked_indices = set()
        
        for attempt in range(max_attempts):
            # Randomly select an index we haven't checked yet
            available_indices = [i for i in range(len(self.cr_objects)) if i not in checked_indices]
            if not available_indices:
                break
            
            random_index = random.choice(available_indices)
            checked_indices.add(random_index)
            candidate_cr = self.cr_objects[random_index]
            
            # Check if this CR is ready
            status = candidate_cr.status()
            if status == "ready":
                return candidate_cr
        
        return None

    def pxc_flip_replicas(self, cr_obj=None): # Replicas 3 -> 5 and then back to 3
        """Toggle replicas between 3 and 5 for a PXC cluster.
        If cr_obj is provided, uses that cluster; otherwise finds a random ready cluster."""
        print(f"Changing the replicas of PXC cluster: 5->3 or 3->5", flush=True)
        # If no cluster provided, find a ready one (without lock to allow parallel scanning)
        if cr_obj is None:
            cr_obj = self._find_ready_cluster()
            if cr_obj is None:
                return False
        
        cluster_id = (cr_obj.name, cr_obj.namespace)
        # Acquire per-cluster lock to prevent concurrent operations on this specific cluster
        cluster_lock = self._get_cluster_lock(cluster_id)
        with cluster_lock:
            try:
                # Get current cluster spec
                current_obj = self.api_instance.get_namespaced_custom_object(
                    name=cr_obj.name,
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                )
                
                # Get current replicas from spec.pxc.size
                current_size = current_obj.get("spec", {}).get("pxc", {}).get("size")
                
                if current_size is None:
                    print(f"ERROR: Cannot find spec.pxc.size for cluster '{cr_obj.name}'", flush=True)
                    return False
                
                # Determine new replica count: toggle between 3 and 5
                if current_size == 3:
                    new_size = 5
                elif current_size == 5:
                    new_size = 3
                else:
                    print(f"WARNING: Cluster '{cr_obj.name}' has replicas={current_size}, expected 3 or 5. Skipping.", flush=True)
                    return False
                
                # Update the size directly (path already validated above)
                current_obj["spec"]["pxc"]["size"] = new_size
                
                # Patch the cluster with updated spec
                self.api_instance.patch_namespaced_custom_object(
                    name=cr_obj.name,
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                    body=current_obj,
                )
                
                print(f"✅ Updated cluster '{cr_obj.name}' replicas from {current_size} to {new_size}", flush=True)
                return True
                
            except ApiException as e:
                print(f"ERROR: Failed to update replicas for cluster '{cr_obj.name}': {e.reason}", flush=True)
                return False
            except Exception as e:
                print(f"ERROR: Unexpected error updating replicas for cluster '{cr_obj.name}': {e}", flush=True)
                return False

    def pxc_flip_max_connections(self, cr_obj=None): #  max_connections -> 100 and 200 backforth via cr.yaml
        """Toggle max_connections between 100 and 200 for a PXC cluster.
        If cr_obj is provided, uses that cluster; otherwise finds a random ready cluster."""
        print(f"Changing the max_connections of PXC cluster: 100->200 or 200->100", flush=True)
        # If no cluster provided, find a ready one (without lock to allow parallel scanning)
        if cr_obj is None:
            cr_obj = self._find_ready_cluster()
            if cr_obj is None:
                return False
        
        cluster_id = (cr_obj.name, cr_obj.namespace)
        # Acquire per-cluster lock to prevent concurrent operations on this specific cluster
        cluster_lock = self._get_cluster_lock(cluster_id)
        with cluster_lock:
            try:
                # Get current cluster spec
                current_obj = self.api_instance.get_namespaced_custom_object(
                    name=cr_obj.name,
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                )
                
                # Get current configuration from spec.pxc.configuration
                pxc_spec = current_obj.get("spec", {}).get("pxc", {})
                current_config = pxc_spec.get("configuration", "")
                
                if not current_config:
                    # If no configuration exists, create a new one with max_connections=100
                    new_config = "[mysqld]\nmax_connections=100\n"
                    current_obj.setdefault("spec", {}).setdefault("pxc", {})["configuration"] = new_config
                    new_max_connections = 100
                else:
                    # Parse the configuration string to find max_connections
                    lines = current_config.split('\n')
                    in_mysqld_section = False
                    max_connections_found = False
                    max_connections_value = None
                    new_lines = []
                    
                    for line in lines:
                        stripped = line.strip()
                        
                        # Check if we're entering [mysqld] section
                        if stripped == "[mysqld]":
                            in_mysqld_section = True
                            new_lines.append(line)
                            continue
                        
                        # Check if we're leaving [mysqld] section
                        if stripped.startswith("[") and stripped != "[mysqld]":
                            in_mysqld_section = False
                            new_lines.append(line)
                            continue
                        
                        # If in mysqld section, look for max_connections
                        if in_mysqld_section and stripped.startswith("max_connections"):
                            max_connections_found = True
                            # Extract current value
                            if "=" in stripped:
                                try:
                                    max_connections_value = int(stripped.split("=", 1)[1].strip())
                                except ValueError:
                                    max_connections_value = None
                            
                            # Toggle the value
                            if max_connections_value == 100:
                                new_max_connections = 200
                            elif max_connections_value == 200:
                                new_max_connections = 100
                            else:
                                # If value is not 100 or 200, default to 100
                                new_max_connections = 100
                            
                            new_lines.append(f"max_connections={new_max_connections}")
                            continue
                        
                        new_lines.append(line)
                    
                    # If max_connections not found, add it to [mysqld] section
                    if not max_connections_found:
                        # Check if [mysqld] section exists
                        if "[mysqld]" in current_config:
                            # Add max_connections after [mysqld] line
                            updated_lines = []
                            for i, line in enumerate(new_lines):
                                updated_lines.append(line)
                                if line.strip() == "[mysqld]":
                                    # Add max_connections right after [mysqld]
                                    updated_lines.append(f"max_connections=100")
                                    new_max_connections = 100
                                    break
                            # Add remaining lines
                            updated_lines.extend(new_lines[i+1:])
                            new_lines = updated_lines
                        else:
                            # No [mysqld] section, add it with max_connections
                            new_lines.insert(0, "[mysqld]")
                            new_lines.insert(1, "max_connections=100")
                            new_max_connections = 100
                    
                    # Reconstruct configuration string
                    new_config = '\n'.join(new_lines)
                    current_obj["spec"]["pxc"]["configuration"] = new_config
                
                # Patch the cluster with updated configuration
                self.api_instance.patch_namespaced_custom_object(
                    name=cr_obj.name,
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                    body=current_obj,
                )
                
                print(f"✅ Updated cluster '{cr_obj.name}' max_connections to {new_max_connections}", flush=True)
                return True
                
            except ApiException as e:
                print(f"ERROR: Failed to update max_connections for cluster '{cr_obj.name}': {e.reason}", flush=True)
                return False
            except Exception as e:
                print(f"ERROR: Unexpected error updating max_connections for cluster '{cr_obj.name}': {e}", flush=True)
                return False

    def pxc_change_password(self, cr_obj=None): # Change DB password via secrets of custom resource
        """Change passwords for root, operator, and xtrabackup keys in Kubernetes secret.
        If cr_obj is provided, uses that cluster; otherwise finds a random ready cluster."""
        print(f"Changing the passwords of PXC cluster: root, operator, xtrabackup", flush=True)
        # If no cluster provided, find a ready one (without lock to allow parallel scanning)
        if cr_obj is None:
            cr_obj = self._find_ready_cluster()
            if cr_obj is None:
                return False
        
        cluster_id = (cr_obj.name, cr_obj.namespace)
        # Acquire per-cluster lock to prevent concurrent operations on this specific cluster
        cluster_lock = self._get_cluster_lock(cluster_id)
        with cluster_lock:
            try:
                # Get current cluster spec to find secret name
                current_obj = self.api_instance.get_namespaced_custom_object(
                    name=cr_obj.name,
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                )
                
                # Get secret name from spec.secretsName or use default format
                spec = current_obj.get("spec", {})
                secret_name = spec.get("secretsName")
                if not secret_name:
                    secret_name = f"{cr_obj.name}-secrets"
                
                # Create CoreV1Api instance for secret operations
                core_v1_api = client.CoreV1Api()
                
                # Get current secret
                try:
                    secret = core_v1_api.read_namespaced_secret(
                        name=secret_name,
                        namespace=cr_obj.namespace
                    )
                except ApiException as e:
                    if e.status == 404:
                        print(f"ERROR: Secret '{secret_name}' not found in namespace '{cr_obj.namespace}'", flush=True)
                        return False
                    raise
                
                # Generate random 10-character alphanumeric passwords
                password_keys = ["root", "operator", "xtrabackup"]
                updated_passwords = {}
                
                for key in password_keys:
                    # Generate random 10-character alphanumeric password
                    new_password = ''.join(random.choices(string.ascii_letters + string.digits, k=10))
                    updated_passwords[key] = new_password
                
                # Create a patch body with stringData (Kubernetes will auto-encode to base64)
                patch_body = V1Secret(
                    string_data=updated_passwords
                )
                
                # Patch the secret using stringData (simpler than base64 encoding manually)
                core_v1_api.patch_namespaced_secret(
                    name=secret_name,
                    namespace=cr_obj.namespace,
                    body=patch_body
                )
                
                print(f"✅ Updated passwords in secret '{secret_name}' for cluster '{cr_obj.name}' (root, operator, xtrabackup)", flush=True)
                return True
                
            except ApiException as e:
                print(f"ERROR: Failed to update passwords for cluster '{cr_obj.name}': {e.reason}", flush=True)
                return False
            except Exception as e:
                print(f"ERROR: Unexpected error updating passwords for cluster '{cr_obj.name}': {e}", flush=True)
                return False

    def get_state_summary(self):
        """Return a simple summary of the deployment."""
        return {
            "deployment_id": self.deployment_id,
            "total_created": self.created_count,
            "total_failed": self.failed_count,
            "total_deleted": self.deleted_count,
            "tracked_resources": len(self.cr_objects),
        }

    def deployer_reload(self):

        """
        Parse all namespaces in constant.K8s_NAMESPACES and add to the CustomResource objects.
        This is helpful when program needs to be reloaded, however this misses some key information like 
        created,deleted,failed and deployment_id
        """

        self.created_count = -1
        self.deleted_count = -1
        self.failed_count = -1
        self.deployment_id = -1

        # Helper for processing the namespaces        
        def process_cr(namespace):
            try:
                crs = self.api_instance.list_namespaced_custom_object(
                    namespace=namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                )
                items = crs.get("items", [])
                if not items:
                    print(f"[INFO] No {self.cr_type} objects found in namespace '{namespace}'", flush=True)
                    return
                for item in items:
                    name = item["metadata"]["name"]
                    cr_obj = CustomResource(name, namespace, self.api_instance, self.cr_type)
                    
                    with self._cr_objects_lock:
                        self.cr_objects.append(cr_obj)
                print(f"[INFO] Added {len(items)} '{self.cr_type} for '{ns}'.", flush=True)
            except ApiException as e:
                if e.status == 404:
                    print(f"[WARN] Namespace '{namespace}' not found or no access.", flush=True)
                else:
                    print(f"[ERROR] Failed to list PXC clusters in '{namespace}': {e.reason}", flush=True)

        threads = []
        for ns in constants.K8S_NAMESPACE:
            t = threading.Thread(target=process_cr, args=(ns,))
            threads.append(t)
            t.start()

        for t in threads:
            t.join()

        print(f"[INFO] Total clusters tracked: {len(self.cr_objects)}", flush=True)



def load_kube_config(kubeconfig_path: str = None):
    """
    Load Kubernetes configuration from the given kubeconfig file.
    Falls back to default kubeconfig path (~/.kube/config) or in-cluster config.
    
    Args:
        kubeconfig_path (str): Optional path to kubeconfig file.

    Returns:
        kubernetes.client.ApiClient: Configured API client.
    """
    try:
        if kubeconfig_path:
            if not os.path.exists(kubeconfig_path):
                raise FileNotFoundError(f"Kubeconfig not found at {kubeconfig_path}")
            config.load_kube_config(config_file=kubeconfig_path)
            print(f"✅ Loaded kubeconfig from: {kubeconfig_path}", flush=True)
        else:
            # Try default location (~/.kube/config)
            default_path = os.path.expanduser("~/.kube/config")
            if os.path.exists(default_path):
                config.load_kube_config(config_file=default_path)
                print(f"✅ Loaded kubeconfig from: {default_path}", flush=True)
            else:
                # Fall back to in-cluster configuration (if running inside a pod)
                config.load_incluster_config()
                print("✅ Loaded in-cluster Kubernetes config", flush=True)

        # Return an ApiClient for direct use
        return client.ApiClient()

    except Exception as e:
        print(f"❌ Failed to load kubeconfig: {e}", flush=True)
        raise


