# k8s_real.py

import os
import random
import re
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
        # Counters are bumped from parallel create/delete threads
        self._stats_lock = threading.Lock()
        # (secret_name, namespace) pairs this run created, deleted in cleanup
        self._created_secrets = set()
        # Per-cluster locks: allows concurrent operations on different clusters, serializes operations on the same cluster
        self._cluster_locks = {}  # Dictionary to store per-cluster locks: {(name, namespace): Lock}
        self._cluster_locks_lock = threading.Lock()  # Lock to protect the _cluster_locks dictionary itself from concurrent modifications

    def _bump(self, counter):
        """Thread-safe increment of a stats counter (created/failed/deleted)."""
        with self._stats_lock:
            setattr(self, counter, getattr(self, counter) + 1)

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
        except (FileNotFoundError, ValueError, yaml.YAMLError) as e:            
            print(f"ERROR: Failed to parse '{yaml_file}': {e}", flush=True)
            return None

    def _should_populate_secret(self):
        """Decide whether to pre-create a user secret for this cr_type.

        The global ``POPULATE_SECRET`` acts as a master switch. When that is
        True we still honour the per-cr-type ``POPULATE_SECRET`` flag in
        ``API_SPECS`` (PG operator manages its own user secrets, so it sets
        this to False).
        """
        if not constants.POPULATE_SECRET:
            return False
        return constants.API_SPECS[self.cr_type].get("POPULATE_SECRET", True)

    def _create_cluster_secret(self, cluster_name, namespace):
        """Create the users secret '<cluster_name>-secrets' for one cluster.

        Called for every cluster just before its CR is created, so clusters
        added later by create_multiple_cr get a secret too. The secret body
        comes from API_SPECS[cr_type]['SECRETS_FILE']. If a secret with that
        name is left over from an earlier run (possibly with rotated
        passwords), it is replaced with the template so every new cluster
        starts from known credentials.

        Returns:
            bool: True if the secret now exists (or none is needed), False on error.
        """
        if not self._should_populate_secret():
            return True

        secrets_file = constants.API_SPECS[self.cr_type].get("SECRETS_FILE")
        if not secrets_file:
            return True

        secret_resource = self.read_yaml_file(secrets_file)
        if secret_resource is None:
            print(f"ERROR: Failed to read secrets YAML file: {secrets_file}", flush=True)
            return False

        secret_name = f"{cluster_name}-secrets"
        secret = V1Secret(
            api_version=secret_resource.get('apiVersion', 'v1'),
            kind=secret_resource.get('kind', 'Secret'),
            metadata=client.V1ObjectMeta(name=secret_name, namespace=namespace),
            type=secret_resource.get('type', 'Opaque'),
            string_data=secret_resource.get('stringData', {}),
        )
        core_v1_api = client.CoreV1Api()
        try:
            try:
                core_v1_api.create_namespaced_secret(namespace=namespace, body=secret)
                print(f"🔐 Created secret '{secret_name}' in namespace '{namespace}'", flush=True)
            except ApiException as e:
                if e.status != 409:
                    raise
                core_v1_api.replace_namespaced_secret(name=secret_name, namespace=namespace, body=secret)
                print(f"🔐 Replaced leftover secret '{secret_name}' in namespace '{namespace}'", flush=True)
        except ApiException as e:
            print(f"ERROR: Failed to create secret '{secret_name}' in namespace '{namespace}': {e.reason}", flush=True)
            return False

        self._track_secret(secret_name, namespace)
        return True

    def _track_secret(self, secret_name, namespace):
        """Remember a secret so delete_created_secrets() removes it in cleanup."""
        with self._stats_lock:
            self._created_secrets.add((secret_name, namespace))

    def _cluster_secret_names(self, cluster_name):
        """Names of the secrets that belong to one of this program's clusters.

        - '<name>-secrets': the users secret this program creates (PXC / PSMDB,
          only when POPULATE_SECRET applies).
        - '<name>-mongodb-encryption-key' (PSMDB): created by the operator, not
          owned by the CR, so it outlives the cluster unless deleted here.
        """
        names = []
        if self._should_populate_secret() and constants.API_SPECS[self.cr_type].get("SECRETS_FILE"):
            names.append(f"{cluster_name}-secrets")
        if self.cr_type == "PSMDB":
            names.append(f"{cluster_name}-mongodb-encryption-key")
        return names

    def delete_created_secrets(self):
        """Delete every secret tracked for this run's clusters (called during cleanup)."""
        with self._stats_lock:
            secrets = list(self._created_secrets)
        if not secrets:
            return 0

        core_v1_api = client.CoreV1Api()
        deleted = 0
        for secret_name, namespace in secrets:
            try:
                core_v1_api.delete_namespaced_secret(name=secret_name, namespace=namespace)
                deleted += 1
                print(f"✅ Deleted secret '{secret_name}' in namespace '{namespace}'", flush=True)
            except ApiException as e:
                if e.status == 404:
                    # Some operator finalizers delete the secret along with the cluster
                    deleted += 1
                else:
                    print(f"❌ Failed to delete secret '{secret_name}' in namespace '{namespace}': {e.reason}", flush=True)
                    continue
            with self._stats_lock:
                self._created_secrets.discard((secret_name, namespace))
        print(f"✅ Deleted {deleted} secret(s) total for '{self.cr_type}'", flush=True)
        return deleted

    def _set_per_cluster_secret_names(self, resource, name):
        """Point the CR at secrets named after this cluster.

        The create YAMLs may hard-code a secret name (e.g. PSMDB's
        spec.secrets.users: cluster1-secrets), which would make every cluster
        share one secret, so a password rotation would hit all clusters at once.
        Overriding it to '<name>-secrets' matches what _create_cluster_secret() makes.
        PG is left alone: its operator manages per-cluster user secrets itself.
        """
        spec = resource.setdefault('spec', {})
        if self.cr_type == "PXC":
            spec['secretsName'] = f"{name}-secrets"
        elif self.cr_type == "PSMDB":
            secrets = spec.get('secrets')
            if not isinstance(secrets, dict):
                secrets = {}
                spec['secrets'] = secrets
            secrets['users'] = f"{name}-secrets"
            # The operator creates this secret; it is tracked and deleted in cleanup.
            secrets['encryptionKey'] = f"{name}-mongodb-encryption-key"

    def create_single_cr(self):
        """Create a single CR resource from a YAML file."""
        try:
            # Read the YAML file
            yaml_file = constants.API_SPECS[self.cr_type]["CR_YAML_FILE"]
            resource = self.read_yaml_file(yaml_file)
            if resource is None:
                self._bump("failed_count")
                print(f"ERROR: Failed to read YAML file: {yaml_file}", flush=True)
                return None
            
            # create_single_cr runs in parallel threads; the increment must be
            # atomic or two threads can pick the same ID (-> duplicate name, 409).
            with self._cr_objects_lock:
                self.deployment_id += 1
                current_id = self.deployment_id
            name = self.cr_type.lower() + '-' + str(current_id)
            resource['metadata']['name'] = name
            self._set_per_cluster_secret_names(resource, name)
            namespace = constants.K8S_NAMESPACE[random.randint(0, len(constants.K8S_NAMESPACE) - 1)]

            # The users secret must exist before the CR, or the operator
            # generates its own with random passwords.
            if not self._create_cluster_secret(name, namespace):
                self._bump("failed_count")
                return None

            self.api_instance.create_namespaced_custom_object(
                namespace=namespace,
                group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                body=resource,
            )
            # The operator creates the PSMDB encryption key secret; track it
            # now so cleanup removes it along with the users secret.
            if self.cr_type == "PSMDB":
                self._track_secret(f"{name}-mongodb-encryption-key", namespace)

            # Create object reference for tracking
            cr_obj = CustomResource(name, namespace, self.api_instance, self.cr_type)
            with self._cr_objects_lock:
                self.cr_objects.append(cr_obj)
            self._bump("created_count")
            print(f"Created '{self.cr_type}' :'{name}' in namespace '{namespace}'", flush=True)
            return cr_obj  # return the created object

        except (ApiException, Exception) as e:
            self._bump("failed_count")
            print(f"ERROR: Failed to create Custom Resource: {e}", flush=True)
            return None
    
    def delete_single_cr(self,name,namespace):
        """Delete a single cluster and remove it from cr_objects.

        Returns:
            bool: True only if the delete request was accepted by the API.
                  False if it failed or the cluster was already gone (404).
        """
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
            self._bump("deleted_count")
            return True
        except ApiException as e:
            if e.status == 404:
                print(f"ERROR: Custom Resource {self.cr_type} : {name} not found in {namespace}.", flush=True)
                # Still try to remove from cr_objects if it exists (cluster was already deleted)
                self._remove_from_cr_objects(name, namespace)
            else:
                print(f"ERROR: Failed to delete {self.cr_type} : {name} in {namespace}: {e.reason}", flush=True)
            return False

    def _find_succeeded_backup(self, cr_name, namespace):
        """Find a completed backup for the given cluster.

        The "completed" state differs per operator (PXC/PG: 'Succeeded',
        PSMDB: 'ready') and comes from API_SPECS[cr_type]['BACKUP_SUCCESS_STATE'].
        """
        try:
            backup_plural = constants.API_SPECS[self.cr_type]["CR_BACKUP_PLURAL_NAME"]
            backup_cluster_field = constants.API_SPECS[self.cr_type]["CR_BACKUP_CLUSTER_FIELD"]
            success_state = constants.API_SPECS[self.cr_type].get("BACKUP_SUCCESS_STATE", "Succeeded")
            backups = self.api_instance.list_namespaced_custom_object(
                namespace=namespace,
                group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                plural=backup_plural,
            )

            # The list response already carries each backup's status, so no
            # per-backup GET is needed. Pick a random completed backup so
            # restores don't always reuse the same (oldest) one.
            candidates = []
            for backup in backups.get("items", []):
                # Check if backup belongs to this cluster (operator-specific field)
                if (backup.get("spec") or {}).get(backup_cluster_field) != cr_name:
                    continue
                status = backup.get("status")
                state = status.get("state") if isinstance(status, dict) else None
                backup_name = (backup.get("metadata") or {}).get("name")
                if backup_name and state == success_state:
                    candidates.append(backup_name)
            return random.choice(candidates) if candidates else None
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

            # Replace the name in metadata and the cluster reference in spec
            # The cluster reference field name varies by operator (e.g. pxcCluster, clusterName, pgCluster)
            backup_cluster_field = constants.API_SPECS[self.cr_type]["CR_BACKUP_CLUSTER_FIELD"]
            backup_resource['metadata']['name'] = backup_name
            backup_resource.setdefault('spec', {})[backup_cluster_field] = cr_name

            try:
                backup_plural = constants.API_SPECS[self.cr_type]["CR_BACKUP_PLURAL_NAME"]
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

            # Replace the name in metadata, cluster reference and backupName in spec
            restore_cluster_field = constants.API_SPECS[self.cr_type]["CR_RESTORE_CLUSTER_FIELD"]
            restore_resource['metadata']['name'] = restore_name
            restore_resource.setdefault('spec', {})[restore_cluster_field] = cr_name
            # PG's restore CR has no backup-name field (it restores from the
            # repo in spec.repoName), so only set it where the CRD supports it.
            backup_name_field = constants.API_SPECS[self.cr_type].get("RESTORE_BACKUP_NAME_FIELD")
            if backup_name_field:
                restore_resource['spec'][backup_name_field] = backup_name

            try:
                restore_plural = constants.API_SPECS[self.cr_type]["CR_RESTORE_PLURAL_NAME"]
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
        restore_plural = constants.API_SPECS[self.cr_type]["CR_RESTORE_PLURAL_NAME"]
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

                if not items:
                    continue

                print(f"🗑️  Found {len(items)} restore(s) in namespace '{namespace}'", flush=True)
                # Guard ThreadPoolExecutor against zero workers (already protected by `if not items`)
                with ThreadPoolExecutor(max_workers=max(1, len(items))) as executor:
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

        print(f"✅ Deleted {deleted_count} restore(s) total for '{self.cr_type}'", flush=True)
        return deleted_count

    def _delete_single_restore(self, restore_name, namespace):
        """Delete a single restore resource."""
        try:
            restore_plural = constants.API_SPECS[self.cr_type]["CR_RESTORE_PLURAL_NAME"]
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
        backup_plural = constants.API_SPECS[self.cr_type]["CR_BACKUP_PLURAL_NAME"]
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

                if not items:
                    continue

                print(f"🗑️  Found {len(items)} backup(s) in namespace '{namespace}'", flush=True)
                with ThreadPoolExecutor(max_workers=max(1, len(items))) as executor:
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

        print(f"✅ Deleted {deleted_count} backup(s) total for '{self.cr_type}'", flush=True)
        return deleted_count

    def _delete_single_backup(self, backup_name, namespace):
        """Delete a single backup resource."""
        try:
            backup_plural = constants.API_SPECS[self.cr_type]["CR_BACKUP_PLURAL_NAME"]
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
        If POPULATE_SECRET is True, each cluster's users secret is created right
        before its CR (see create_single_cr).

        Returns:
            int: Number of CRs actually created
        """
        if constants.MAX_CR <= 0:
            print(f"⚠️  MAX_CR is {constants.MAX_CR}, nothing to create.", flush=True)
            return 0

        created_count = 0

        with ThreadPoolExecutor(max_workers=max(1, constants.MAX_CR)) as executor:
            # Each thread reads the YAML file independently in create_single_cr
            futures = [executor.submit(self.create_single_cr) for _ in range(constants.MAX_CR)]
            for future in as_completed(futures):
                result = future.result()
                if result is not None:
                    created_count += 1

        print(f"✅ Created {created_count} cluster(s) out of {constants.MAX_CR} requested for '{self.cr_type}'.", flush=True)
        return created_count

    def delete_all_crs(self):
        """Delete all the resources created."""
        # Snapshot the list under the lock so concurrent modifications by
        # delete_single_cr (-> _remove_from_cr_objects) can't corrupt iteration.
        with self._cr_objects_lock:
            snapshot = list(self.cr_objects)

        count = len(snapshot)
        if count == 0:
            print(f"ℹ️  No '{self.cr_type}' clusters to delete.", flush=True)
            return

        with ThreadPoolExecutor(max_workers=max(1, count)) as executor:
            futures = [
                executor.submit(self.delete_single_cr, item.name, item.namespace)
                for item in snapshot
            ]
            deleted = sum(1 for future in as_completed(futures) if future.result())

        print(f"✅ Deleted {deleted} of {count} '{self.cr_type}' cluster(s).", flush=True)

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

        # Snapshot the list under the lock - delete_single_cr mutates self.cr_objects
        # via _remove_from_cr_objects, so iterating directly would be unsafe.
        with self._cr_objects_lock:
            cr_snapshot = list(self.cr_objects)

        # Iterate through the snapshot.
        # Stop when we've deleted random_delete_count clusters or processed all available clusters
        for cluster_obj in cr_snapshot:
            # Stop if we've deleted enough clusters
            if deleted_count >= random_delete_count:
                break
            
            cluster_id = (cluster_obj.name, cluster_obj.namespace)
            
            # Skip if already deleted
            if cluster_id in deleted_crs:
                continue
            
            # Acquire per-cluster lock ONLY when we're about to delete this specific cluster
            cluster_lock = self._get_cluster_lock(cluster_id)
            with cluster_lock:
                # Double-check the cluster hasn't been deleted by another thread
                if cluster_id in deleted_crs:
                    continue

                # One status check per cluster, done under the lock so it can't
                # go stale before the delete. In SAFE_MODE only ready clusters
                # are deleted.
                status = cluster_obj.status()
                if constants.SAFE_MODE and status != "ready":
                    continue

                # Delete the cluster
                try:
                    # delete_single_cr handles removal from cr_objects and the
                    # deleted_count stat; count only deletes the API accepted.
                    if not self.delete_single_cr(cluster_obj.name, cluster_obj.namespace):
                        continue
                    deleted_crs.add(cluster_id)
                    deleted_count += 1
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

        if random_create_count <= 0:
            print(f"ℹ️  No clusters to create this round (random_create_count=0).", flush=True)
            return 0

        created_count = 0

        with ThreadPoolExecutor(max_workers=max(1, random_create_count)) as executor:
            # Each thread will read the YAML file independently in create_single_cr
            futures = [executor.submit(self.create_single_cr) for _ in range(random_create_count)]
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
        If cr_obj is provided, uses that cluster; otherwise finds a random ready cluster (if SAFE_MODE) or any cluster (if not SAFE_MODE)."""
        print(f"Changing the replicas of PXC cluster: 5->3 or 3->5", flush=True)
        # If no cluster provided, find one based on SAFE_MODE
        if cr_obj is None:
            if constants.SAFE_MODE:
                cr_obj = self._find_ready_cluster()
            else:
                cr_obj = self.get_random_cr()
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
                
                # Patch only the changed field (JSON merge patch). Sending the
                # whole object would include metadata.resourceVersion, and since
                # the operator keeps updating status, the patch would often be
                # rejected with 409 Conflict. The same applies to every update
                # operation below.
                self.api_instance.patch_namespaced_custom_object(
                    name=cr_obj.name,
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                    body={"spec": {"pxc": {"size": new_size}}},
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
        If cr_obj is provided, uses that cluster; otherwise finds a random ready cluster (if SAFE_MODE) or any cluster (if not SAFE_MODE)."""
        print(f"Changing the max_connections of PXC cluster: 100->200 or 200->100", flush=True)
        # If no cluster provided, find one based on SAFE_MODE
        if cr_obj is None:
            if constants.SAFE_MODE:
                cr_obj = self._find_ready_cluster()
            else:
                cr_obj = self.get_random_cr()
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
                    body={"spec": {"pxc": {"configuration": current_obj["spec"]["pxc"]["configuration"]}}},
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
        If cr_obj is provided, uses that cluster; otherwise finds a random ready cluster (if SAFE_MODE) or any cluster (if not SAFE_MODE)."""
        print(f"Changing the passwords of PXC cluster: root, operator, xtrabackup", flush=True)
        # If no cluster provided, find one based on SAFE_MODE
        if cr_obj is None:
            if constants.SAFE_MODE:
                cr_obj = self._find_ready_cluster()
            else:
                cr_obj = self.get_random_cr()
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
                
                # Generate random 10-character alphanumeric passwords for the
                # configured password keys for this operator type.
                password_keys = constants.API_SPECS[self.cr_type].get("PASSWORD_KEYS", [])
                if not password_keys:
                    print(f"WARNING: No PASSWORD_KEYS configured for '{self.cr_type}', skipping password change", flush=True)
                    return False
                updated_passwords = {}

                for key in password_keys:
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
                
                print(f"✅ Updated passwords in secret '{secret_name}' for cluster '{cr_obj.name}' (keys={password_keys})", flush=True)
                return True
                
            except ApiException as e:
                print(f"ERROR: Failed to update passwords for cluster '{cr_obj.name}': {e.reason}", flush=True)
                return False
            except Exception as e:
                print(f"ERROR: Unexpected error updating passwords for cluster '{cr_obj.name}': {e}", flush=True)
                return False

    # Changing grace period triggers a rolling restart, which calls a blocking operation
    def pxc_change_grace_period(self, cr_obj=None):
        """Change grace period by +1 or -1 seconds randomly (PXC-specific).
        Updates spec.pxc.gracePeriod.
        If cr_obj is provided, uses that cluster; otherwise finds a random ready cluster (if SAFE_MODE) or any cluster (if not SAFE_MODE)."""
        print(f"Changing the grace period of PXC cluster by ±1 second randomly", flush=True)
        # If no cluster provided, find one based on SAFE_MODE
        if cr_obj is None:
            if constants.SAFE_MODE:
                cr_obj = self._find_ready_cluster()
            else:
                cr_obj = self.get_random_cr()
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
                
                # Get current grace period from spec.pxc.gracePeriod
                pxc_spec = current_obj.get("spec", {}).get("pxc", {})
                current_grace_period = pxc_spec.get("gracePeriod")
                
                if current_grace_period is None:
                    print(f"ERROR: Cannot find spec.pxc.gracePeriod for cluster '{cr_obj.name}'", flush=True)
                    return False
                
                # Ensure it's an integer
                try:
                    current_grace_period = int(current_grace_period)
                except (ValueError, TypeError):
                    print(f"ERROR: Invalid grace period value '{current_grace_period}' for cluster '{cr_obj.name}'", flush=True)
                    return False
                
                # Randomly choose +1 or -1
                change_amount = random.choice([1, -1])
                new_grace_period = current_grace_period + change_amount
                
                # Ensure grace period doesn't go negative (minimum 0)
                if new_grace_period < 0:
                    new_grace_period = 0
                    print(f"⚠️  Grace period would be negative, setting to 0 instead", flush=True)
                
                # Update the grace period
                current_obj["spec"]["pxc"]["gracePeriod"] = new_grace_period
                
                # Patch the cluster with updated spec
                self.api_instance.patch_namespaced_custom_object(
                    name=cr_obj.name,
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                    body={"spec": {"pxc": {"gracePeriod": new_grace_period}}},
                )
                
                change_direction = f"+{change_amount}" if change_amount > 0 else str(change_amount)
                print(f"✅ Updated cluster '{cr_obj.name}' grace period from {current_grace_period} to {new_grace_period} ({change_direction} second)", flush=True)
                return True
                
            except ApiException as e:
                print(f"ERROR: Failed to update grace period for cluster '{cr_obj.name}': {e.reason}", flush=True)
                return False
            except Exception as e:
                print(f"ERROR: Unexpected error updating grace period for cluster '{cr_obj.name}': {e}", flush=True)
                return False

    # ------------------------------------------------------------------
    # Helper: pick a cluster for an update operation, honouring SAFE_MODE
    # ------------------------------------------------------------------
    def _pick_cluster_for_update(self, cr_obj):
        """Return a cluster object to operate on, or None if none available."""
        if cr_obj is not None:
            return cr_obj
        if constants.SAFE_MODE:
            return self._find_ready_cluster()
        return self.get_random_cr()

    # ==================================================================
    # Percona Server for MongoDB (PSMDB) update operations
    # ==================================================================
    def psmdb_flip_replicas(self, cr_obj=None):
        """Toggle replica set size between 3 and 5 for a PSMDB cluster.

        Updates spec.replsets[*].size for every replset in the cluster.
        If cr_obj is provided, uses that cluster; otherwise picks one based on SAFE_MODE.
        """
        print("Changing the replicas of PSMDB cluster: 5->3 or 3->5", flush=True)
        cr_obj = self._pick_cluster_for_update(cr_obj)
        if cr_obj is None:
            return False

        cluster_id = (cr_obj.name, cr_obj.namespace)
        cluster_lock = self._get_cluster_lock(cluster_id)
        with cluster_lock:
            try:
                current_obj = self.api_instance.get_namespaced_custom_object(
                    name=cr_obj.name,
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                )

                replsets = current_obj.get("spec", {}).get("replsets")
                if not isinstance(replsets, list) or not replsets:
                    print(f"ERROR: spec.replsets missing/empty for cluster '{cr_obj.name}'", flush=True)
                    return False

                changed = False
                for rs in replsets:
                    current_size = rs.get("size")
                    if current_size == 3:
                        rs["size"] = 5
                        changed = True
                    elif current_size == 5:
                        rs["size"] = 3
                        changed = True
                    else:
                        print(
                            f"WARNING: Replset '{rs.get('name', '?')}' on '{cr_obj.name}' has size={current_size}, expected 3 or 5. Skipping this replset.",
                            flush=True,
                        )

                if not changed:
                    print(f"ℹ️  No replset on cluster '{cr_obj.name}' had size 3 or 5; nothing to flip.", flush=True)
                    return False

                self.api_instance.patch_namespaced_custom_object(
                    name=cr_obj.name,
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                    body={"spec": {"replsets": replsets}},
                )

                print(f"✅ Flipped replicas for PSMDB cluster '{cr_obj.name}'", flush=True)
                return True

            except ApiException as e:
                print(f"ERROR: Failed to update replicas for cluster '{cr_obj.name}': {e.reason}", flush=True)
                return False
            except Exception as e:
                print(f"ERROR: Unexpected error updating replicas for cluster '{cr_obj.name}': {e}", flush=True)
                return False

    def psmdb_change_password(self, cr_obj=None):
        """Rotate passwords in the PSMDB users secret for a cluster.

        Looks up `spec.secrets.users` (defaults to `<cluster>-secrets`) and rotates
        every key listed in API_SPECS[cr_type]['PASSWORD_KEYS'].
        """
        print("Changing PSMDB passwords (admin/backup/user/cluster-admin/monitor)", flush=True)
        cr_obj = self._pick_cluster_for_update(cr_obj)
        if cr_obj is None:
            return False

        cluster_id = (cr_obj.name, cr_obj.namespace)
        cluster_lock = self._get_cluster_lock(cluster_id)
        with cluster_lock:
            try:
                current_obj = self.api_instance.get_namespaced_custom_object(
                    name=cr_obj.name,
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                )

                # PSMDB stores the users secret name under spec.secrets.users
                secrets_spec = current_obj.get("spec", {}).get("secrets", {}) or {}
                secret_name = secrets_spec.get("users") or f"{cr_obj.name}-secrets"

                core_v1_api = client.CoreV1Api()
                try:
                    core_v1_api.read_namespaced_secret(
                        name=secret_name,
                        namespace=cr_obj.namespace,
                    )
                except ApiException as e:
                    if e.status == 404:
                        print(f"ERROR: Secret '{secret_name}' not found in namespace '{cr_obj.namespace}'", flush=True)
                        return False
                    raise

                password_keys = constants.API_SPECS[self.cr_type].get("PASSWORD_KEYS", [])
                if not password_keys:
                    print(f"WARNING: No PASSWORD_KEYS configured for '{self.cr_type}', skipping password change", flush=True)
                    return False

                updated_passwords = {
                    key: ''.join(random.choices(string.ascii_letters + string.digits, k=10))
                    for key in password_keys
                }

                core_v1_api.patch_namespaced_secret(
                    name=secret_name,
                    namespace=cr_obj.namespace,
                    body=V1Secret(string_data=updated_passwords),
                )

                print(
                    f"✅ Updated passwords in secret '{secret_name}' for PSMDB cluster '{cr_obj.name}' (keys={password_keys})",
                    flush=True,
                )
                return True

            except ApiException as e:
                print(f"ERROR: Failed to update passwords for cluster '{cr_obj.name}': {e.reason}", flush=True)
                return False
            except Exception as e:
                print(f"ERROR: Unexpected error updating passwords for cluster '{cr_obj.name}': {e}", flush=True)
                return False

    # ==================================================================
    # Percona PostgreSQL (PG) update operations
    # ==================================================================
    def pg_flip_replicas(self, cr_obj=None):
        """Toggle replicas between 3 and 5 for a Percona PG cluster.

        Updates spec.instances[*].replicas for every instance set.
        """
        print("Changing the replicas of PG cluster: 5->3 or 3->5", flush=True)
        cr_obj = self._pick_cluster_for_update(cr_obj)
        if cr_obj is None:
            return False

        cluster_id = (cr_obj.name, cr_obj.namespace)
        cluster_lock = self._get_cluster_lock(cluster_id)
        with cluster_lock:
            try:
                current_obj = self.api_instance.get_namespaced_custom_object(
                    name=cr_obj.name,
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                )

                instances = current_obj.get("spec", {}).get("instances")
                if not isinstance(instances, list) or not instances:
                    print(f"ERROR: spec.instances missing/empty for cluster '{cr_obj.name}'", flush=True)
                    return False

                changed = False
                for inst in instances:
                    current_replicas = inst.get("replicas")
                    if current_replicas == 3:
                        inst["replicas"] = 5
                        changed = True
                    elif current_replicas == 5:
                        inst["replicas"] = 3
                        changed = True
                    else:
                        print(
                            f"WARNING: Instance '{inst.get('name', '?')}' on '{cr_obj.name}' has replicas={current_replicas}, expected 3 or 5. Skipping this instance.",
                            flush=True,
                        )

                if not changed:
                    print(f"ℹ️  No instance on cluster '{cr_obj.name}' had replicas 3 or 5; nothing to flip.", flush=True)
                    return False

                self.api_instance.patch_namespaced_custom_object(
                    name=cr_obj.name,
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                    body={"spec": {"instances": instances}},
                )

                print(f"✅ Flipped replicas for PG cluster '{cr_obj.name}'", flush=True)
                return True

            except ApiException as e:
                print(f"ERROR: Failed to update replicas for cluster '{cr_obj.name}': {e.reason}", flush=True)
                return False
            except Exception as e:
                print(f"ERROR: Unexpected error updating replicas for cluster '{cr_obj.name}': {e}", flush=True)
                return False

    def pg_change_password(self, cr_obj=None):
        """Rotate a PG user's password in the operator-managed user secret.

        Per the Percona Operator for PostgreSQL docs, the operator creates a
        secret named ``<clusterName>-pguser-<userName>`` for every user:

          * If ``spec.users`` is unset, the operator creates one default user
            whose name matches the cluster name, so the secret is
            ``<clusterName>-pguser-<clusterName>``.
          * If ``spec.users`` is set, every entry gets a secret named
            ``<clusterName>-pguser-<entry.name>`` unless ``spec.users[].secretName``
            overrides it.

        We rotate the first user we find. Rotation is done by patching the
        secret with a new ``password`` and an empty ``verifier``; the
        operator regenerates the SCRAM-SHA-256 verifier and applies the new
        password to PostgreSQL on its next reconcile.
        """
        print("Changing the password of a PG cluster user", flush=True)
        cr_obj = self._pick_cluster_for_update(cr_obj)
        if cr_obj is None:
            return False

        cluster_id = (cr_obj.name, cr_obj.namespace)
        cluster_lock = self._get_cluster_lock(cluster_id)
        with cluster_lock:
            try:
                current_obj = self.api_instance.get_namespaced_custom_object(
                    name=cr_obj.name,
                    namespace=cr_obj.namespace,
                    group=constants.API_SPECS[self.cr_type]["CR_API_GROUP"],
                    version=constants.API_SPECS[self.cr_type]["CR_API_VERSION"],
                    plural=constants.API_SPECS[self.cr_type]["CR_PLURAL_NAME"],
                )

                # Decide which user to rotate and which secret holds it.
                users = current_obj.get("spec", {}).get("users") or []
                if users:
                    first_user = users[0] or {}
                    user_name = first_user.get("name")
                    if not user_name:
                        print(
                            f"ERROR: spec.users[0] on '{cr_obj.name}' has no 'name' field",
                            flush=True,
                        )
                        return False
                    secret_name = (
                        first_user.get("secretName")
                        or f"{cr_obj.name}-pguser-{user_name}"
                    )
                else:
                    # Default flow: operator creates a user matching the cluster name.
                    user_name = cr_obj.name
                    secret_name = f"{cr_obj.name}-pguser-{user_name}"

                core_v1_api = client.CoreV1Api()
                try:
                    core_v1_api.read_namespaced_secret(
                        name=secret_name,
                        namespace=cr_obj.namespace,
                    )
                except ApiException as e:
                    if e.status == 404:
                        print(
                            f"ERROR: PG user secret '{secret_name}' not found in namespace "
                            f"'{cr_obj.namespace}'. The operator may not have created it yet.",
                            flush=True,
                        )
                        return False
                    raise

                new_password = ''.join(
                    random.choices(string.ascii_letters + string.digits, k=10)
                )
                # Set the new password and clear the verifier - the operator
                # will regenerate the SCRAM-SHA-256 verifier on its next
                # reconcile and apply the password to PostgreSQL.
                patch_body = V1Secret(
                    string_data={"password": new_password, "verifier": ""}
                )

                core_v1_api.patch_namespaced_secret(
                    name=secret_name,
                    namespace=cr_obj.namespace,
                    body=patch_body,
                )

                print(
                    f"✅ Rotated password for PG user '{user_name}' "
                    f"(secret '{secret_name}') on cluster '{cr_obj.name}'",
                    flush=True,
                )
                return True

            except ApiException as e:
                print(
                    f"ERROR: Failed to update password for cluster '{cr_obj.name}': {e.reason}",
                    flush=True,
                )
                return False
            except Exception as e:
                print(
                    f"ERROR: Unexpected error updating password for cluster '{cr_obj.name}': {e}",
                    flush=True,
                )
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

    def _is_own_cluster_name(self, name):
        """True if `name` looks like a cluster this program creates ('<cr_type>-<n>')."""
        return re.fullmatch(rf"{re.escape(self.cr_type.lower())}-\d+", name) is not None

    def adopt_existing_crs(self):
        """Track clusters (and their users secrets) left behind by earlier runs.

        Used by cleanup mode. Only CRs named '<cr_type>-<n>' (the names
        create_single_cr generates) are adopted, so clusters created by hand
        or by other tools in the same namespaces are never touched. The
        cluster's secrets (see _cluster_secret_names) are adopted too, if they exist.

        Returns:
            list[CustomResource]: the adopted clusters.
        """
        self.deployer_reload(name_filter=self._is_own_cluster_name)
        with self._cr_objects_lock:
            adopted = list(self.cr_objects)

        core_v1_api = client.CoreV1Api()
        for cr_obj in adopted:
            for secret_name in self._cluster_secret_names(cr_obj.name):
                try:
                    core_v1_api.read_namespaced_secret(name=secret_name, namespace=cr_obj.namespace)
                except ApiException as e:
                    if e.status != 404:
                        print(f"[WARN] Could not check secret '{secret_name}' in '{cr_obj.namespace}': {e.reason}", flush=True)
                    continue
                self._track_secret(secret_name, cr_obj.namespace)
        return adopted

    def deployer_reload(self, name_filter=None):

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
                added = 0
                for item in items:
                    name = item["metadata"]["name"]
                    if name_filter is not None and not name_filter(name):
                        continue
                    cr_obj = CustomResource(name, namespace, self.api_instance, self.cr_type)

                    with self._cr_objects_lock:
                        self.cr_objects.append(cr_obj)
                    added += 1
                print(f"[INFO] Added {added} '{self.cr_type}' for '{namespace}'.", flush=True)
            except ApiException as e:
                if e.status == 404:
                    print(f"[WARN] Namespace '{namespace}' not found or no access.", flush=True)
                else:
                    print(f"[ERROR] Failed to list {self.cr_type} clusters in '{namespace}': {e.reason}", flush=True)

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
    Load Kubernetes configuration and return an ApiClient.

    Lookup order:
      1. ``kubeconfig_path`` (the --kubeconfig CLI flag)
      2. ``constants.KUBECONFIG_PATH``
      3. the ``KUBECONFIG`` environment variable (may list several files)
      4. ``~/.kube/config``
      5. in-cluster configuration (when running inside a pod)

    Args:
        kubeconfig_path (str): Optional path to kubeconfig file.

    Returns:
        kubernetes.client.ApiClient: Configured API client.
    """
    try:
        explicit_path = kubeconfig_path or constants.KUBECONFIG_PATH
        if explicit_path:
            explicit_path = os.path.expanduser(explicit_path)
            if not os.path.exists(explicit_path):
                raise FileNotFoundError(f"Kubeconfig not found at {explicit_path}")
            config.load_kube_config(config_file=explicit_path)
            print(f"✅ Loaded kubeconfig from: {explicit_path}", flush=True)
        elif os.environ.get("KUBECONFIG") or os.path.exists(os.path.expanduser("~/.kube/config")):
            # With no config_file the client reads $KUBECONFIG (merging
            # multiple files if listed) and falls back to ~/.kube/config.
            config.load_kube_config()
            source = os.environ.get("KUBECONFIG") or "~/.kube/config"
            print(f"✅ Loaded kubeconfig from: {source}", flush=True)
        else:
            # Fall back to in-cluster configuration (if running inside a pod)
            config.load_incluster_config()
            print("✅ Loaded in-cluster Kubernetes config", flush=True)

        # Return an ApiClient for direct use
        return client.ApiClient()

    except Exception as e:
        print(f"❌ Failed to load kubeconfig: {e}", flush=True)
        raise
