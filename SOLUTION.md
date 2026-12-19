# ABC Motors: what we built and how to explain it

For the team. Read sections 1 and 2, your own role in section 3, and section 8.
For the timed script, see `DEMO.md`. For commands, see `README.md`.

## 1. The solution in 60 seconds

**The problem**
- ABC Motors keeps production, quality and sales data in separate systems.
- So simple questions are hard to answer: Which plant has quality problems? How long does a car wait before it is sold?

**What we built**
- A pipeline on AWS. You upload a day's files, and it cleans them, combines them and updates the KPIs.
- The result is a star schema: two tables of events (production and sales) surrounded by five tables that
  describe them (date, vehicle, plant, dealer, defect).

**The result**
- After Days 1-3: **19 production rows, 15 sales rows, 22,059,000 INR net revenue** (2.2 crore).
- Loading Day 2 a second time changed nothing.
- All 221 reconciliation checks passed. They compare our final numbers with the original files.

## 2. What we use, and why

| Component | What it is | Why we use it |
|---|---|---|
| **S3** | File storage | Cheap, durable, and every other service can read it |
| **Lambda** | A small function that runs when something happens | Checks that a batch has files, then starts the pipeline |
| **Step Functions** | Runs steps in order | Queues batches, retries once, and sends an alert on failure |
| **Spark on ECS Fargate** | Spark processes tables; Fargate runs it without a server to manage | We pay only while a batch is running |
| **Delta Lake** | Parquet files (compact column storage) plus a log of changes | Gives us MERGE: insert, update or delete in one safe step |
| **Bronze** | The original text, as it arrived | We can always go back to the source |
| **Silver** | Cleaned data, one row per business key | Bad rows are set aside in quarantine with a reason |
| **Gold** | The star schema | Simple, fast questions |
| **Athena views** | SQL directly on files in S3 | No database to run, and each KPI is defined once |
| **OpenTofu** | Infrastructure written as code; the open-source version of Terraform | The same setup can be rebuilt with one command |
| **SNS** | Sends notifications | Failure alerts (set up, but not tested, and no email is subscribed) |
| **Dashboard** | One HTML file built from the Athena views by `fetch.py` | Opens anywhere. It is a snapshot, not live |

## 3. By role

Everyone is scored individually, so learn your own part well and the basics of the others.

### Presenter / lead
- **Your part:** the business problem, the flow from file to KPI, and the demo.
- **Know by heart:** section 1, and the move from Glue to Fargate.
- **Expect:** "What business decision does this help with?"
  - Example: build time and rework by plant show where to look first. Lead time shows which models wait longest for a buyer.

### Data pipeline
- **Your part:** `silver.py`, `gold.py` and `reconcile.py` in `abc_motors/`.
- **Know:**
  - **Business key:** what makes a row unique. Order + VIN for production, invoice + line for sales.
  - **MERGE rule:** apply a change only if it is newer, or has the same time but different content.
  - **Quarantine:** bad rows are kept with a reason, never silently dropped.
  - **Reconciliation:** expected totals are rebuilt from Bronze, then compared with Silver and Gold.
- **Expect:** "What if Day 2 arrives again after Day 3?" Nothing changes, because Day 3's changes are newer.

### Cloud / infrastructure
- **Your part:** `infra/main.tf` and `lambda/trigger.py`.
- **Know:**
  - **The trigger:** a `_READY` file is uploaded last, so we never start on half a batch.
  - **IAM roles (permissions):** each part has its own. The Spark job can read the landing files but not change them.
  - **The queue:** only one batch writes at a time, because two at once could corrupt the tables.
  - **Network:** the job can make outgoing HTTPS connections only. Nothing can connect in.
- **Expect:** "What does it cost?" See section 7.

### Analytics / dashboard
- **Your part:** `sql/kpis.sql` and the dashboard.
- **Know these formulas:**
  - **First-pass yield** = cars that passed their first inspection without rework / cars inspected
  - **Defects per 100 vehicles** = 100 x defects / all units built
  - **Average selling price** = net revenue / cars sold
  - **Discount rate** = discount / gross amount
  - **Lead time** = invoice date - production completion date
- **Expect:** "Why is first-pass yield only 25%?" Only 4 of 19 cars have inspection data, and 1 of those 4 passed first time.

## 4. Why this instead of that

**Fargate, not Glue?**
- Glue (AWS's managed Spark service) was our first design. AWS refused to create Glue jobs on our new account.
- EMR Serverless, another option, had a limit of 0 on our account.
- Our code is standard PySpark, so it runs on Fargate and could move to Glue later with small start-up changes.

**Step Functions, not Airflow (MWAA)?**
- Airflow is good for many linked jobs, but its managed version costs money even when idle.
- We have one short pipeline, and Step Functions charges per step.

**S3 event + Lambda, not a timer or EventBridge?**
- A timer wastes checks, or makes data wait.
- EventBridge (AWS's event router) would also work. It is more useful when many systems need the same event.

**Athena, not Redshift?**
- Redshift is a full data warehouse, suited to large data and many users.
- Ours is about 1.4 MB, queried now and then. Athena charges per query.

**Delta, not plain Parquet?**
- Plain Parquet files cannot be updated in place. We would have to rewrite them ourselves.
- Delta adds MERGE, and a write either fully happens or does not happen at all.

**OpenTofu, not CDK or CloudFormation?**
- It uses the widely known Terraform language and shows a clear plan before any change.
- CDK and CloudFormation are also good, but they are for AWS only.

**An HTML dashboard, not Power BI or QuickSight?**
- Power BI Desktop runs only on Windows, and we use a Mac. QuickSight needs its own sign-up.
- Our dashboard reads the same Athena views those tools could use later.

## 5. Scaling

**Be honest first:** we have not load-tested this, and our data is tiny (137 source rows on Day 1). Even 1,000
times more is only about 137,000 rows, which one machine should handle. The design needs to change at tens of
millions of rows.

**What would change**
- **More power:** give Fargate more CPU and memory first. After that, use Glue or EMR, which spread work over many machines.
- **Reconciliation:** check only the dates a batch touched. Today it re-reads everything.
- **Partitions (folders by date):** facts are split by month today. With more data, we could split by day.
- **The queue:** one batch at a time is safe but could become slow. We would group files into bigger batches, or
  add a locking service so that several can write safely.

**What already helps**
- **Partition pruning:** Athena skips months you do not ask for. One month scanned 120 bytes, against 281 for all.

**What stays the same**
- Bronze, Silver and Gold, the star schema, the MERGE rules and the KPI definitions.

## 6. Limits, and honest answers

- **No quality inspection file.** It was in the brief but not in our files. The loader is built and tested, and waiting for it.
- **No bad rows in our files.** Quarantine is empty on AWS. We proved it works with tests.
- **INR only.** We had no exchange rates, so other currencies go to quarantine.
- **No history for dealers and plants.** If a dealer's region changes, we keep only the new one. This is called
  SCD Type 1. Keeping history would be Type 2.
- **Defects per 100 looks lower than it may be.** The brief divides by all units built, including cars never inspected.
- **We deployed as the root user,** the account's all-powerful login. In production we would use a limited role.
- **The failure alert is untested.**

## 7. Cost

Based on AWS list prices in US East and our own run times. Compute only; smaller charges are not included.

| What | Cost |
|---|---|
| One batch (2 to 4 minutes on Fargate, 4 vCPU and 8 GB) | about 1 US cent (ours ranged from 0.8 to 1.4) |
| Our four successful runs today | about 4 to 5 US cents |
| One batch a day for a month | about 0.30 to 0.45 US dollars |
| Athena | 5 US dollars per TB scanned; our queries scan a few KB |

- Nothing runs between batches, so there is no hourly compute cost while idle.
- After judging, `tofu -chdir=infra destroy` deletes everything, data included. **Not before.**

## 8. Top 10 cross-questions

1. **What does idempotent mean?** Running the same thing twice gives the same result. We loaded Day 2 twice, and the totals did not move.
2. **What is CDC?** Change data capture: the source sends only what changed, marked insert, update or delete. Our Day 2 and Day 3 files work this way.
3. **Why keep Bronze if Silver is cleaner?** If a cleaning rule is wrong, we can fix it and reprocess the original data.
4. **What is grain, and why does it matter?** What one row stands for. Two inspections for one car must not create two production rows, or we would count its hours twice, so we combine inspections first.
5. **What is a surrogate key?** Our own number for a car or dealer. A dealer unknown today gets a placeholder key, and the details are filled in later under the same key.
6. **What happens to deleted rows?** They are removed from Gold so KPIs are right, and kept in Silver, marked as deleted, for audit.
7. **The Day 3 README says 14 sales. Why do you have 15?** 14 plus 2 inserts minus 1 delete is 15, and rebuilding from the source files also gives 15.
8. **What happens if a run fails?** It retries once, then sends an alert. Running it again is safe because repeated loads do not change the totals.
9. **Is this real time?** No, it works in batches, and one batch takes about 3 to 5 minutes. The source sends daily files, so streaming would add cost without a benefit.
10. **What would you do with one more week?** Add the inspection file, keep dealer history, test the alerts, replace the root login, and deploy automatically from Git.
