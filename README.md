# ABC Motors data platform

Turns production, quality and dealer files into one star schema on AWS: five dimensions, two facts,
incremental loads, and a reconciliation that runs on every batch.

```
 files + _READY marker
        |
   S3 landing/ --event--> Lambda --> Step Functions --> Spark job on Fargate
                          (checks     (queue, retry,        |
                           batch)      SNS on failure)      v
                                      Bronze --> Silver --> Gold --> Reconciliation
                                      raw text   clean,     star     source = Silver = Gold,
                                      + batch    MERGE,     schema   or the run fails
                                      details    quarantine   |
                                                              v
                                                    Athena KPI views (SQL)
```

Region: `us-east-1`. The AWS resources are defined in `infra/main.tf` (OpenTofu, the open-source
Terraform). The Athena tables and views are created by `scripts/cloud.py publish`.

## Run it

It is already deployed, with Days 1-3 loaded. In a new terminal:

```bash
cd ~/hackathon/abc-motors && source env.sh            # Python, Java, AWS profile and region
aws sts get-caller-identity                           # if this fails: aws login --profile abc-motors

python scripts/cloud.py load DAY2                     # upload a batch to S3 and wait (3 to 5 minutes)
python scripts/cloud.py report                        # print every KPI view
python scripts/cloud.py report v_kpi_sales_total      # or just one
python scripts/cloud.py sql "SELECT * FROM cdc_daily ORDER BY load_ts"
python -m pytest tests                                # on the laptop, no AWS needed
```

To deploy to an empty account:

```bash
tofu -chdir=infra init && tofu -chdir=infra apply     # add -var alert_email=you@example.com for alerts
# wait about five minutes: a new S3 notification takes a while to become active
python scripts/cloud.py load DAY1
python scripts/cloud.py publish                       # once: creates the Athena tables and KPI views
python scripts/cloud.py load DAY2
python scripts/cloud.py load DAY3
```

`tofu -chdir=infra destroy` deletes everything, data included.

## Where things are

| Path | What it holds |
|---|---|
| `abc_motors/` | The PySpark pipeline: `bronze.py`, `silver.py`, `gold.py`, `reconcile.py` |
| `sql/kpis.sql` | The KPI views |
| `lambda/trigger.py` | Checks a batch and starts the pipeline |
| `infra/main.tf` | All AWS resources and IAM roles |
| `scripts/cloud.py` | Load, publish, report and ad hoc SQL |
| `tests/` | 18 tests, including all three supplied days |
| `data/` | The supplied Day 1-3 files, unchanged |

## Expected results

| After | Fact_Production | Fact_Sales | Production I/U/D | Sales I/U/D |
|---|---|---|---|---|
| Day 1 | 18 | 13 | 18 / 0 / 0 | 13 / 0 / 0 |
| Day 2 | 20 | 14 | 2 / 1 / 0 | 2 / 1 / 1 |
| Day 3 | 19 | 15 | 0 / 2 / 1 | 2 / 1 / 1 |
| Day 2 again | 19 | 15 | 0 / 0 / 0 | 0 / 0 / 0 |

The Day 3 README in the source pack says 14 sales rows. 14 + 2 inserts - 1 delete is 15, and the
source files agree.

## Gold model

| Table | Grain or key | Notes |
|---|---|---|
| Fact_Production | one row per production order per VIN | completed orders only |
| Fact_Sales | one row per invoice line | each line holds one VIN |
| Dim_Date, Dim_Vehicle, Dim_Plant, Dim_Dealer, Dim_Defect | surrogate key | -1 = Unknown; Defect 0 = No Defect |

## Decisions

| Question | What we do | Why |
|---|---|---|
| Same batch loaded twice? | MERGE on business keys; apply a change only if its `change_timestamp` is newer or its content differs | Totals cannot move, and an old batch cannot undo a newer one |
| Deleted or cancelled rows? | Removed from Gold, kept in Silver with `is_deleted` | KPIs stay simple and the audit trail survives |
| Order with no inspection data? | Defects, rework and first-pass stay NULL | "Not inspected" is not "zero defects" |
| Several inspections per order? | Summed to order level before the join | Joining first would repeat production hours |
| VIN or dealer not in a master file yet? | Placeholder dimension row, filled in later under the same key | No fact is lost or rewritten |
| Bad row? Malformed file? | Quarantined with a reason; the rest of the batch loads | Nothing is dropped silently |
| How do we know Gold is right? | Expected totals are rebuilt from raw Bronze, not from Silver | A bug in Silver cannot hide itself |
| Why Fargate, not AWS Glue? | Same PySpark code, in the public Spark 3.5 image | We designed for Glue, but AWS refused to create Glue jobs on our new account |
| Two batches arrive together? | Step Functions queues them and runs the oldest first | Two writers on one Delta table in S3 could corrupt it |

## Limits

- One Fargate task runs Spark on a single machine (4 vCPU, 8 GB). To scale past that, run the same code on
  Glue or EMR, which spread the work over many machines.
- Spark and Delta libraries are downloaded at the start of every run. In production, build an image with them inside.
- **Quality Inspection JSON was not in the source pack.** The loader for it is built and tested, but Day 1
  orders have no defect data. First-pass yield covers only the orders whose Day 2 or Day 3 record carries it.
- Defects per 100 vehicles divides by all units, as the brief defines it, so uninspected cars make it look lower.
- No defect master was supplied, so severity reads "Not supplied".
- Only INR is accepted. Other currencies are quarantined, because no exchange rates were supplied.
- Dimensions keep current values only (SCD Type 1).
- Reconciliation takes its list of rejected rows from Silver's quarantine, so it would not notice a good row
  that was quarantined by mistake. Quarantine counts are logged on every run for that reason.
- Reconciliation re-reads all of Bronze. At large volumes, limit it to the affected dates.
