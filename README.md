## Capacity testing of PXC Operator( Will be extended later)

Intention of this exercise is to check how well the operator copes up with increased number of PXC clusters.
This is how it works

1. Create PXC clusters (configurable)
2. Tests are performed at random intervals( min and max intervals are configurable) and tests are run for duration configured.
3. Following tests are run for the PXC clusters
    - Backup of the cluster(only when cluster is in ready state)
    - Restore of the cluster(only when cluster is in ready state and has a backup which is in succeeded state)
    - Flip replicas of PXC between 3 and 5
    - Flip max_connections of mysql between 100 and 200
    - Change the password of users root,operator,xtrabackup
    - Bulk delete of PXC clusters, ensuring that total clusters don't go below threshold (configurable)
    - Buld create of PXC clusters, ensuring that total clusters don't go above the max capping(configurable)

    Whole intention of this exercise is to trigger operator reconciliation cycles and observe the behaviour.
4. Once all the test duration is completed, all the objects like backup,restore,pxc clusters are cleaned up.


## How to run

1. Install crd.yaml and operator.yaml, configure MAX_CONCURRENT_RECONCILES env in the operator if needed
2. Configure the values in constant.py 
3. Replace appropriate values like PMM address,storage details, secrets in resources/masked-* files before moving them so that it matches the entries in constants.py
4. Ensure kubernetes cluster can be reached by having appropriate kubeconfig or pass the details of kubeconfig via args

## How to analyze results

Metrics are captured by proper configuration and following metrics can help in identifying issues. Anamolies can be extremely valuable in this scenario.


1. Reconcile errors and requeuing 
2. Reconcile time
3. Work queue Depth
4. Database clusters in Initializing and Error state

## Things to add for testing

1. Add dataset, as of today there is no data present on the Databases. Explore the easiest option to test on dataset like 100GB,200GB,500GB,1TB without taking too much time to get the DB up and running.
