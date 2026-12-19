# 5-minute demo

## Before you start

```bash
cd ~/hackathon/abc-motors && source env.sh
aws sts get-caller-identity          # must show an account number; if not: aws login --profile abc-motors
open ~/hackathon/abc-motors-dashboard/dashboard.html
```

Open two AWS console tabs, both in **US East (N. Virginia)**: the Step Functions state machine
`abc-motors-dev-pipeline`, and the S3 bucket.

**About a minute before you speak, start the replay.** It takes 3 to 5 minutes.

```bash
python scripts/cloud.py load DAY2
```

Use a second terminal for the other commands, and run `source env.sh` there too.

## Script

### 0:00 The problem (30 seconds)

*Show: the dashboard.*

> ABC Motors builds cars in several plants and sells them through dealers. Production, quality and sales
> sit in separate systems, so nobody can easily answer "which plant has quality problems?" or "how long
> does a car wait before it is sold?" We bring those files into one model that answers both.

### 0:30 Architecture (60 seconds)

*Show: the Step Functions run that is in progress.*

> We upload a batch to S3, and a small marker file last, so we never start on half a batch. The marker
> triggers a Lambda, which checks the files and starts Step Functions. That runs our Spark job on Fargate.
>
> Bronze keeps the raw text exactly as it arrived. Silver cleans it. Gold is a star schema with five
> dimensions and two facts. Athena runs SQL on Gold. No server stays on between batches, and all of it
> is defined in code.

### 1:30 Loading twice is safe (60 seconds)

*Show: `upsert` in `abc_motors/silver.py`.*

> Days 2 and 3 contain inserts, updates and deletes. We MERGE on the business key: order plus VIN for
> production, invoice plus line for sales. A change is applied only if it is newer than what we hold, or
> has the same timestamp but different content.
>
> Right now we are reloading Day 2, after Day 3 is already in. A simple overwrite would bring back old
> values. Ours should change nothing, and we will check that at the end.

### 2:30 Bad data (45 seconds)

*Show: `tests/test_data_quality.py`.*

> A bad row goes to a quarantine table with the reason and the original text. The rest of the batch still
> loads. The files we were given have no bad rows, so quarantine is empty on AWS. We prove the rules with
> tests: short VINs, negative hours, duplicates, a wrong net amount, even a malformed file.

### 3:15 Reconciliation (45 seconds)

```bash
python scripts/cloud.py sql "SELECT status, count(*) AS checks FROM reconciliation GROUP BY status"
```

> After every load we rebuild the expected totals from the raw Bronze rows and compare them with Silver
> and Gold. We start from Bronze because checking Gold only against Silver would miss a mistake in Silver.
> If one number differs, the run fails.
>
> It also settled a question for us. The Day 3 README expects 14 sales rows, but we had 15. Rebuilding from
> the source files also gives 15: 14 plus 2 inserts minus 1 delete.

### 4:00 From Glue to Fargate (30 seconds)

> We designed this for AWS Glue, but AWS refused to create Glue jobs on our new account. Our code is
> standard PySpark, so we moved it to Fargate. We changed how it starts, its permissions and how it sends
> metrics. The data logic stayed the same.

### 4:30 The proof (30 seconds)

```bash
python scripts/cloud.py sql "SELECT batch_id, source, source_inserts, source_updates, source_deletes, gold_inserted, gold_updated, gold_deleted FROM cdc_daily ORDER BY load_ts DESC, source LIMIT 4"
python scripts/cloud.py report v_kpi_sales_total
```

> The Day 2 file held 2 production inserts and 1 update, and 2 sales inserts, 1 update and 1 delete. Gold
> changed by zero. We still have 15 cars sold and 2.2 crore rupees of net revenue.

**If the load has not finished,** say so and run the same commands. Day 2 was already replayed on AWS
earlier, and those rows are in the table.

## Five likely questions

**1. What happens if the job fails halfway?**
Step Functions retries it once, then sends a failure message to an SNS topic. A rerun is safe, because every
write either replaces its own batch or is a MERGE. *If asked: we have not tested the alert, and no email
address is subscribed yet.*

**2. Your first-pass yield is 25%. Is the factory that bad?**
We cannot say. Only 4 of the 19 cars have inspection data, and 1 of those 4 passed first time. The quality
inspection file was not in our source pack. We store "not inspected" as NULL, not as zero defects, because
zero would make quality look better than we know it is.

**3. How would this handle 100 million rows?**
Not as it is: one Fargate task is a single machine. The same PySpark code can run on Glue or EMR, across many
machines. The facts are already partitioned by month. We would also limit reconciliation to the dates a batch
touched, because today it re-reads all of Bronze. We have not load-tested it.

**4. Why Delta Lake, and not plain Parquet or a database?**
Delta stores Parquet files and adds MERGE and all-or-nothing commits. With plain Parquet we would have to
rewrite files ourselves for each update. A warehouse such as Redshift would also work, but it is more than
this data volume needs.

**5. How is it secured?**
The bucket blocks public access, encrypts data and refuses connections without TLS. Each part has its own IAM
role: the Spark job can read the landing files but cannot change them. There are no passwords or keys in the
code. *If asked: we deployed as the account's root user because of time. In production we would use a limited
deployment role.*

## Numbers to remember

| | |
|---|---|
| Rows after Day 3 | 19 production, 15 sales |
| Net revenue | 22,059,000 INR (2.2 crore) |
| Average selling price | 1,470,600 INR |
| Average build time | 17.1 hours |
| First-pass yield | 25% (1 of 4 inspected cars) |
| Automated tests | 18, all passing |
