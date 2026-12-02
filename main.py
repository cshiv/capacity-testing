import argparse
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

from kubernetes import client

import constants
import k8s


def run_tests(api_instance, cr_type):
    """Run the full capacity-testing flow for a single cr_type (e.g. 'PXC')."""
    banner = f"=== Capacity testing for: {cr_type} ==="
    print("\n" + "=" * len(banner), flush=True)
    print(banner, flush=True)
    print("=" * len(banner) + "\n", flush=True)

    deployer = k8s.Deployer(api_instance, cr_type)

    # Cleanup lives in `finally` so that an unexpected error or Ctrl+C during
    # creation / the operation loop never leaves clusters, backups or
    # restores behind.
    try:
        deployer.create_all_crs()
        _run_operations(deployer, cr_type)
    finally:
        _cleanup(deployer, cr_type)


def run_cleanup(api_instance, cr_type, assume_yes=False):
    """Cleanup-only mode: delete what earlier runs of this program left behind.

    Clusters are matched by the names this program generates
    ('<cr_type>-<n>', e.g. 'pg-3'), so other clusters in the namespaces are
    left alone. Restores and backups are deleted for every item in the
    configured namespaces, the same as the cleanup at the end of a run.
    """
    banner = f"=== Cleanup for: {cr_type} ==="
    print("\n" + "=" * len(banner), flush=True)
    print(banner, flush=True)
    print("=" * len(banner) + "\n", flush=True)

    deployer = k8s.Deployer(api_instance, cr_type)
    adopted = deployer.adopt_existing_crs()

    print(f"[{cr_type}] Namespaces: {constants.K8S_NAMESPACE}", flush=True)
    if adopted:
        names = ", ".join(f"{c.namespace}/{c.name}" for c in adopted)
        print(f"[{cr_type}] Clusters to delete ({len(adopted)}): {names}", flush=True)
    else:
        print(f"[{cr_type}] No clusters created by this program were found.", flush=True)
    if deployer._created_secrets:
        names = ", ".join(f"{ns}/{n}" for n, ns in sorted(deployer._created_secrets))
        print(f"[{cr_type}] Secrets to delete: {names}", flush=True)
    print(f"[{cr_type}] All {cr_type} restores and backups in these namespaces will also be deleted.", flush=True)

    if not assume_yes and not _confirm(f"[{cr_type}] Proceed with cleanup? [y/N] "):
        print(f"[{cr_type}] Cleanup skipped.", flush=True)
        return

    _cleanup(deployer, cr_type)


def _confirm(prompt):
    """Ask a yes/no question on stdin; anything but y/yes (or no stdin) is no."""
    try:
        answer = input(prompt)
    except EOFError:
        print("\nNo input available; use --yes to skip the confirmation.", flush=True)
        return False
    return answer.strip().lower() in ("y", "yes")


def _run_operations(deployer, cr_type):
    """Wait for startup, then run random operations for TEST_DURATION seconds."""
    # Wait for clusters to start up and get ready
    print(
        f"[{cr_type}] Waiting {constants.STARTUP_TIME} seconds for clusters to start up and get ready...",
        flush=True,
    )
    time.sleep(constants.STARTUP_TIME)

    # Run backup, restore, and update operations tests for the specified duration
    print(
        f"[{cr_type}] Starting backup, restore, and update operations tests for {constants.TEST_DURATION} seconds...",
        flush=True,
    )
    update_operations = constants.API_SPECS[cr_type].get("UPDATE_OPERATIONS", [])
    print(f"[{cr_type}] Configured update operations: {update_operations}", flush=True)

    # Build list of all available operations
    available_operations = ["backup", "restore"]
    available_operations.extend(update_operations)
    print(f"[{cr_type}] Available operations: {available_operations}", flush=True)

    if not available_operations:
        print(f"[{cr_type}] No operations configured; skipping operation loop.", flush=True)
    else:
        start_time = time.time()
        end_time = start_time + constants.TEST_DURATION

        # Unified operation runner - finds ready cluster once, then randomly selects operation
        while time.time() < end_time:
            try:
                ready_cluster = deployer._find_ready_cluster()
            except Exception as e:
                # A transient API error (429/5xx/timeout) while polling status
                # must not abort the run; treat it as "none ready" and retry.
                print(f"[{cr_type}] ERROR: Failed to look up a ready cluster: {e}", flush=True)
                ready_cluster = None

            if ready_cluster is None:
                # No ready clusters available, wait a random time before retrying
                wait_time = random.uniform(
                    constants.RANDOM_INTERVAL_MIN, constants.RANDOM_INTERVAL_MAX
                )
                remaining_time = end_time - time.time()
                if remaining_time <= 0:
                    break
                wait_time = max(1, int(min(wait_time, remaining_time)))
                print(
                    f"[{cr_type}] No ready clusters available. Retrying in {wait_time} seconds...",
                    flush=True,
                )
                time.sleep(wait_time)
                continue

            # Randomly select which operation to run
            operation_type = random.choice(available_operations)
            result = None
            operation_label = ""

            try:
                if operation_type == "backup":
                    operation_label = "Backup"
                    result = deployer.create_backup(ready_cluster)
                elif operation_type == "restore":
                    operation_label = "Restore"
                    result = deployer.create_restore(ready_cluster)
                elif operation_type in update_operations:
                    operation_label = f"Update Operation ({operation_type})"
                    if hasattr(deployer, operation_type):
                        operation_method = getattr(deployer, operation_type)
                        result = operation_method(ready_cluster)
                    else:
                        print(
                            f"[{cr_type}] WARNING: Method '{operation_type}' not found on Deployer for cr_type='{cr_type}'. Skipping.",
                            flush=True,
                        )
                        # Skip remaining handling and just sleep before the next iteration
                        result = None
                        operation_type = "__skipped__"

                # Unified result checking for all operations
                # For backup/restore: None = failure, truthy = success
                # For update operations: None = success (no exception), False = failure, truthy = success
                if operation_type in update_operations:
                    if result is False:
                        print(
                            f"[{cr_type}] [{operation_label}] Operation failed for cluster '{ready_cluster.name}'. Will retry...",
                            flush=True,
                        )
                    else:
                        print(
                            f"[{cr_type}] [{operation_label}] Successfully executed on cluster '{ready_cluster.name}'",
                            flush=True,
                        )
                elif operation_type in ("backup", "restore"):
                    if result is None:
                        if operation_type == "restore":
                            print(
                                f"[{cr_type}] [Restore] No succeeded backup found for cluster '{ready_cluster.name}'. Will retry...",
                                flush=True,
                            )
                        else:
                            print(
                                f"[{cr_type}] [Backup] Operation failed for cluster '{ready_cluster.name}'. Will retry...",
                                flush=True,
                            )
                    else:
                        print(
                            f"[{cr_type}] [{operation_label}] Successfully executed on cluster '{ready_cluster.name}'",
                            flush=True,
                        )
            except Exception as e:
                print(
                    f"[{cr_type}] ERROR: [{operation_label}] Error executing on cluster '{ready_cluster.name}': {e}",
                    flush=True,
                )

            # Wait random time before next operation
            wait_time = random.uniform(
                constants.RANDOM_INTERVAL_MIN, constants.RANDOM_INTERVAL_MAX
            )
            remaining_time = end_time - time.time()
            if remaining_time <= 0:
                break
            wait_time = int(min(wait_time, remaining_time))
            if wait_time > 0:
                print(
                    f"[{cr_type}] Next operation will be executed in {wait_time} seconds...",
                    flush=True,
                )
                time.sleep(wait_time)

        print(
            f"[{cr_type}] Tests completed, total duration = {constants.TEST_DURATION} seconds",
            flush=True,
        )


def _cleanup(deployer, cr_type):
    """Delete resources in order (restores -> backups -> clusters -> secrets).

    Each step is guarded so a failure in one still lets the others run.
    """
    print(f"\n[{cr_type}] 🧹 Starting cleanup process...", flush=True)

    steps = [
        ("restores", deployer.delete_all_restores),
        ("backups", deployer.delete_all_backups),
        (f"{cr_type} clusters", deployer.delete_all_crs),
        ("secrets created by this run", deployer.delete_created_secrets),
    ]
    for label, step in steps:
        print(f"[{cr_type}] Deleting all {label}...", flush=True)
        try:
            step()
        except Exception as e:
            print(f"[{cr_type}] ERROR: Failed to delete {label}: {e}", flush=True)

    print(f"[{cr_type}] ✅ Cleanup completed!", flush=True)


def _validate_config():
    """Validate constants before doing any kubernetes work."""
    if not isinstance(constants.ITEMS_TO_PARSE, (list, tuple)) or not constants.ITEMS_TO_PARSE:
        print(
            "ERROR: ITEMS_TO_PARSE must be a non-empty list of operator keys "
            "(any subset of 'PXC', 'PSMDB', 'PG').",
            flush=True,
        )
        return False

    unknown = [item for item in constants.ITEMS_TO_PARSE if item not in constants.API_SPECS]
    if unknown:
        print(
            f"ERROR: Unknown ITEMS_TO_PARSE entries {unknown}. "
            f"Allowed keys: {sorted(constants.API_SPECS.keys())}",
            flush=True,
        )
        return False

    if not (0 <= constants.DEVIATION_PERCENTAGE <= 100):
        print(
            f"ERROR: DEVIATION_PERCENTAGE must be between 0 and 100. "
            f"Current value: {constants.DEVIATION_PERCENTAGE}",
            flush=True,
        )
        return False

    if constants.MAX_CR < 0:
        print(f"ERROR: MAX_CR must be >= 0. Current value: {constants.MAX_CR}", flush=True)
        return False

    return True


def main():
    parser = argparse.ArgumentParser(description='Capacity testing for Percona Kubernetes operators')
    parser.add_argument('--kubeconfig', type=str, help='Path to kubeconfig file (optional)')
    parser.add_argument(
        '--mode',
        choices=['run', 'cleanup'],
        default='run',
        help="'run' (default): create clusters, run operations, then clean up. "
             "'cleanup': only delete clusters, secrets, backups and restores left by earlier runs.",
    )
    parser.add_argument('--yes', '-y', action='store_true', help='Skip the confirmation prompt in cleanup mode')
    args = parser.parse_args()

    if not _validate_config():
        sys.exit(1)

    if args.mode == 'run':
        print(
            f"Starting the Capacity testing for the following items: {constants.ITEMS_TO_PARSE} "
            f"(parallel={constants.RUN_PARALLEL})",
            flush=True,
        )
    else:
        print(f"Starting cleanup for the following items: {constants.ITEMS_TO_PARSE}", flush=True)

    # For testing - > 100GB, 500GB , 1TB
    try:
        k8s_client = k8s.load_kube_config(kubeconfig_path=args.kubeconfig)
        api_instance = client.CustomObjectsApi(k8s_client)
    except Exception as e:
        print(f"ERROR: Failed to load kubeconfig / create API client: {e}", flush=True)
        sys.exit(1)

    items = list(constants.ITEMS_TO_PARSE)

    if args.mode == 'cleanup':
        # Sequential on purpose: each item may stop and ask for confirmation.
        for cr_type in items:
            try:
                run_cleanup(api_instance, cr_type, assume_yes=args.yes)
            except Exception as e:
                print(f"ERROR: Cleanup for '{cr_type}' raised an exception: {e}", flush=True)
        return

    if constants.RUN_PARALLEL and len(items) > 1:
        print(f"🚀 Running tests for {items} in parallel...", flush=True)
        with ThreadPoolExecutor(max_workers=len(items)) as executor:
            futures = {
                executor.submit(run_tests, api_instance, cr_type): cr_type
                for cr_type in items
            }
            for future in as_completed(futures):
                cr_type = futures[future]
                try:
                    future.result()
                except Exception as e:
                    print(f"ERROR: Tests for '{cr_type}' raised an exception: {e}", flush=True)
    else:
        for cr_type in items:
            try:
                run_tests(api_instance, cr_type)
            except Exception as e:
                print(f"ERROR: Tests for '{cr_type}' raised an exception: {e}", flush=True)
                # Continue with the next cr_type so a failure in one operator
                # doesn't block testing the others.


if __name__ == "__main__":
    main()
