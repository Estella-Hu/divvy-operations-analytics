# Cloud Spark Validation Runbook

## Purpose

This experiment runs the historical verification script on Google
Cloud Serverless for Apache Spark and compares its results against
an independent raw-CSV baseline.

The original batch completed successfully. Repeating it is optional
and consumes cloud resources.

## Recorded environment

| Setting | Recorded value |
|---|---|
| Project | `divvy-final-project` |
| Region | `us-central1` |
| Bucket | `divvy-final-project-558244501740-data` |
| Batch | `divvy-history-check-001` |
| Service account | `divvy-spark@divvy-final-project.iam.gserviceaccount.com` |
| Subnetwork | `default` in `us-central1` |
| Resolved runtime | `2.2.91` |
| Spark version | `3.5.3` |

The original submission omitted a runtime version and resolved to
2.2.91. The example below requests the 2.2 runtime line explicitly;
it does not pin the exact patch version.

## Prerequisites

Before submitting a new batch:

- Use a project with billing enabled.
- Enable the Dataproc, Compute Engine, and Cloud Storage APIs.
- Provide a bucket accessible to the runtime service account.
- Provide a suitable subnetwork with Private Google Access and
  required internal connectivity.
- Give the runtime service account the Dataproc Worker role.
- Give that account access to input, staging, and output objects.
- Ensure the submitting identity can create batches and act as
  the runtime service account.

The recorded setup used `roles/dataproc.worker` on the project and
`roles/storage.objectAdmin` on the selected bucket.

No service-account key file was created.

## Input and script

Use the repository script:

```text
pipelines/divvy/verify_history_cloud.py
```

The recorded input object was:

```text
gs://divvy-final-project-558244501740-data/input/trips_202512.csv
```

It was extracted from `202512-divvy-tripdata.zip`.
The archive SHA-256 matched the local source:

```text
bd171dbffa690aec3024b3605b86ec5120706eebc9d9bff69358130c58faed9a
```

In the original Cloud Shell workspace, the script was located at:

```text
$HOME/divvy-cloud/verify_history_cloud.py
```

For reproduction, copy the repository script to that location or
adjust the command to its actual path.

## Optional new submission

Run in Cloud Shell only when intentionally repeating the experiment.

The example uses a new batch ID and output directory to preserve
the original evidence. Choose another unused ID for subsequent runs.

```bash
gcloud dataproc batches submit pyspark \
  "$HOME/divvy-cloud/verify_history_cloud.py" \
  --project=divvy-final-project \
  --region=us-central1 \
  --batch=divvy-history-check-002 \
  --version=2.2 \
  --service-account=divvy-spark@divvy-final-project.iam.gserviceaccount.com \
  --subnet=projects/divvy-final-project/regions/us-central1/subnetworks/default \
  --deps-bucket=gs://divvy-final-project-558244501740-data \
  --staging-bucket=divvy-final-project-558244501740-data \
  --ttl=20m \
  --properties=dataproc.tier=standard,spark.driver.cores=4,spark.driver.memory=8g,spark.driver.memoryOverhead=2g,spark.executor.cores=4,spark.executor.memory=8g,spark.executor.memoryOverhead=2g,spark.dynamicAllocation.enabled=false,spark.executor.instances=2 \
  --async \
  -- \
  --input=gs://divvy-final-project-558244501740-data/input/trips_202512.csv \
  --output=gs://divvy-final-project-558244501740-data/results/history-check-002
```

These identifiers belong to the recorded project. Another user
must substitute their own project, bucket, account, and subnetwork.

`--staging-bucket` takes the bucket name without `gs://`.
The script's input and output arguments use full `gs://` paths.

The 20-minute TTL limits workload lifetime; it is not a monetary
spending cap.

## Inspect the recorded batch

The following command reads the original batch status:

```bash
gcloud dataproc batches describe divvy-history-check-001 \
  --project=divvy-final-project \
  --region=us-central1 \
  --format="yaml(state,stateMessage,runtimeConfig.version,runtimeInfo)"
```

The recorded final state was `SUCCEEDED`.

Read the original result:

```bash
gcloud storage cat \
  'gs://divvy-final-project-558244501740-data/results/history-check-001/part-*'
```

For a new run, replace `001` with its actual batch/output identifier.

## Recorded results

All six comparisons passed:

- December-start positive-duration trip count: 140,522.
- Total duration: 108,505,003,838,000 microseconds.
- Trip count restricted to at most 24 hours: 140,400.
- Restricted total duration: 97,531,440,869,000 microseconds.
- Average duration: 12.87 minutes.
- Restricted average duration: 11.58 minutes.

The reported analysis time was 17.99 seconds.
It excludes resource provisioning and output writing.

## Evidence

Committed copies are available at:

- [Result report](../submission_evidence/divvy/evidence/cloud/history-check-001-report.json)
- [Batch metadata](../submission_evidence/divvy/evidence/cloud/history-check-001-batch.json)
- [Verification script](../pipelines/divvy/verify_history_cloud.py)

## Interpretation

The run establishes successful cloud execution and agreement with
the independent baseline.

It does not establish distributed speedup or prove that multiple
workers executed tasks. The configured executor count and partition
count alone are insufficient evidence for those claims.

Usage metrics were absent from the downloaded batch metadata.
Actual cost cannot be inferred as zero from missing metrics.

The stored objects remain after the workload finishes. Preserve
required evidence before any later cleanup.