# Full 1e9-row load from an AWS EC2 instance into Aura

Step by step. Companion to [`AURA-RUNBOOK.md`](AURA-RUNBOOK.md) (which covers the load
itself) and [`dlt-aura.toml`](dlt-aura.toml).

---

## 0. The one decision that matters

**Put the EC2 instance in the same AWS region as your Aura instance.**

The writer sends ~120 GB over roughly 100,000 batches. Bandwidth is irrelevant —
about 5.6 MB/s sustained. **Round-trip latency is the entire game:**

| EC2 ↔ Aura RTT | Pure waiting added to the run |
|---|---|
| ~1 ms (same region) | **1.7 min** |
| ~5 ms (same continent) | 8.3 min |
| ~30 ms (cross-continent) | 50 min |
| ~80 ms (laptop over domestic broadband) | **2.2 hours** |

Find your Aura region in the console (the instance detail panel shows cloud provider and
region) and match it. If your Aura is on GCP or Azure rather than AWS, use that provider's
VM instead — the steps below translate directly.

---

## 1. Instance sizing

The writer is I/O-bound, not compute-bound. Modest is fine.

| | Recommended | Minimum | Why |
|---|---|---|---|
| Instance | `c6i.2xlarge` (8 vCPU, 16 GB) | `c6i.xlarge` (4 vCPU, 8 GB) | 16 concurrent Bolt workers, mostly waiting on the network |
| Storage | `gp3`, **150 GB**, 3000 IOPS, 250 MB/s | 100 GB | 18 GB `cp.csv` + ~2 GB run state + OS + headroom |
| OS | Amazon Linux 2023 or Ubuntu 22.04+ | | |

**RAM is not a constraint.** The id map holds only Customers and ProductGroups —
1,010,000 entries, ~150 MB. The billion Summary nodes never enter it; that is the
point of bridge mode.

**Do not use instance-store (ephemeral) volumes for the run state.** `control.sqlite`
is what makes the load resumable, and it must survive a stop/start.

Rough cost: 8 hours on `c6i.2xlarge` plus 150 GB `gp3` is on the order of a few
dollars. Check current pricing.

---

## 2. Launch

```bash
REGION=us-east-1          # must match your Aura region
KEY=my-keypair

aws ec2 run-instances \
  --region "$REGION" \
  --image-id resolve:ssm:/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64 \
  --instance-type c6i.2xlarge \
  --key-name "$KEY" \
  --block-device-mappings '[{"DeviceName":"/dev/xvda","Ebs":{"VolumeSize":150,"VolumeType":"gp3","Iops":3000,"Throughput":250,"DeleteOnTermination":true}}]' \
  --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=dlt-loader}]' \
  --count 1
```

**Security group:** only *outbound* access is needed — TCP 7687 to Aura (plus 443 for
package installs and S3). No inbound beyond SSH from your IP.

**If your Aura instance has an IP allowlist**, add the EC2 public IP (or the NAT gateway
IP) before step 6, or `doctor` will fail with a connection timeout.

```bash
ssh -i ~/.ssh/$KEY.pem ec2-user@<public-ip>      # Ubuntu: ubuntu@
```

---

## 3. Toolchain

```bash
# Amazon Linux 2023
sudo dnf install -y gcc gcc-c++ make git sqlite tmux
# Ubuntu
# sudo apt update && sudo apt install -y build-essential git sqlite3 tmux

curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
source "$HOME/.cargo/env"
rustc --version
```

`gcc` is needed because `rusqlite` is built with the `bundled` feature (it compiles
SQLite from source) and `blake3` uses a C fast path. Everything else is pure Rust.

---

## 4. Build

```bash
git clone <your-repo> dlt && cd dlt          # or scp the tree up
cargo build --release --manifest-path rust/Cargo.toml
ls -lh rust/target/release/dlt               # ~16 MB
```

Takes a few minutes on 8 vCPU. No TCC/`DEVELOPER_DIR` workarounds here — those were
macOS-only.

---

## 5. Get the data onto the instance

18 GB. Go via S3 rather than `scp` from a laptop: domestic upstream will take hours and
will not resume cleanly.

**From your machine:**

```bash
aws s3 mb s3://my-dlt-staging --region "$REGION"
aws s3 cp test_data/customer_product_group/ s3://my-dlt-staging/cpg/ \
  --recursive --exclude '*' --include '*.csv'
```

**On the instance** (same region, so this transfer is fast and free):

```bash
mkdir -p ~/dlt/test_data/customer_product_group
aws s3 sync s3://my-dlt-staging/cpg/ ~/dlt/test_data/customer_product_group/
ls -lh ~/dlt/test_data/customer_product_group/
# cp.csv ~18G, customers.csv ~23M, products.csv ~364K
```

The instance needs an IAM role with `s3:GetObject` on that bucket, or configured
credentials.

Then regenerate the small JSONL inputs **on the instance** — only Customer and
ProductGroup need converting, about 1 second:

```bash
cd ~/dlt
python3 tools/cpg_to_jsonl.py \
  --src test_data/customer_product_group \
  --out test_data/cpg_jsonl \
  --no-cp              # customers + products only; cp.csv is read directly
```

`cp.csv` is **not** converted. Bridge mode reads it directly — converting it would
produce ~286 GB of JSONL for no benefit.

Verify:

```bash
wc -l test_data/cpg_jsonl/customer/*.jsonl       # 1,000,000
wc -l test_data/cpg_jsonl/productgroup/*.jsonl   # 10,000
```

---

## 6. Configure and prove the connection

```bash
cd ~/dlt/test_data
sed -i 's|neo4j+s://CHANGEME.databases.neo4j.io|neo4j+s://<your-id>.databases.neo4j.io|' dlt-aura.toml
export NEO4J_AUTH='neo4j:<password>'

~/dlt/rust/target/release/dlt --config dlt-aura.toml doctor
```

`doctor` performs real writes, so it validates TLS, credentials, the IP allowlist and
write permission in one go — two minutes well spent before a multi-hour run.

**Expect a routing warning and ignore it.** neo4rs logs "does not yet implement
client-side routing" for any `neo4j+s://` URI, but it has no ROUTE machinery at all —
it opens a direct Bolt connection to the host in the URI, which is what Aura's
single-primary endpoint wants.

| Result | Action |
|---|---|
| `6 passed, 0 failed` | proceed |
| connection timeout | Aura IP allowlist is blocking the EC2 IP |
| auth failure | check `NEO4J_AUTH` is `user:password` |

For credentials beyond a quick test, pull from Secrets Manager rather than exporting a
literal:

```bash
export NEO4J_AUTH=$(aws secretsmanager get-secret-value \
  --secret-id aura/loader --query SecretString --output text)
```

---

## 7. Scan

```bash
~/dlt/rust/target/release/dlt --config dlt-aura.toml scan
# scan complete: 1001010000 node rows, 0 relationship rows
```

Walks 18 GB to find newline boundaries and registers ~100,000 chunks. Local only —
Aura is untouched. A few minutes on gp3. Safe to re-run.

---

## 8. Load

**Use `tmux`.** The run is multi-hour and an SSH drop must not kill it.

```bash
tmux new -s load
cd ~/dlt/test_data
export NEO4J_AUTH='neo4j:<password>'
~/dlt/rust/target/release/dlt --config dlt-aura.toml load-nodes 2>&1 | tee load.log
# detach: Ctrl-b then d      reattach: tmux attach -t load
```

Two waves, ordered automatically:

- **wave 0** — 1,010,000 Customer + ProductGroup nodes, ~10 s, builds the id map
- **wave 1** — 1e9 bridge rows, each creating a Summary node and both relationships in
  one transaction

No separate relationship phase and no `resolve` step.

**Expect 3–6 hours.** 2.8 h if Aura sustains the 100,000 rows/s measured locally;
plan for 5–6.

---

## 9. Monitor

From a second SSH session:

```bash
cd ~/dlt/test_data

# progress
watch -n 60 'sqlite3 state-aura/control.sqlite \
  "SELECT state, count(*) FROM chunk WHERE entity='"'"'Summary'"'"' GROUP BY 1;"'

# contention — max_attempts above 1 means batches are deadlocking
sqlite3 state-aura/control.sqlite \
  "SELECT max(attempts), sum(attempts>1), count(*) FROM chunk WHERE entity='Summary';"

# host
iostat -x 5 ; top
```

On the 2M-row trial `max(attempts)` was 1 with zero retries. If it climbs on Aura, lower
`node_workers` from 16.

`node_workers` is set to **24**, which has been tested against the target Aura instance
(31 GB heap) without heap pressure.

**Raising it further is not automatically faster.** Measured on a small local server
(1 GiB heap), 2M real rows, batch 10000: 4 workers gave 105k rows/s, 8 gave 111k, and
**16 dropped to 83k**. That curve reflects that server's limits rather than Aura's, but
it shows the knob can go the wrong way. Before committing 32 to a multi-hour run,
calibrate on a slice:

```bash
head -2000001 customer_product_group/cp.csv > slice/cp.csv   # point files= at it
# run with 24, then 32, and compare rows/s
```

If a smaller instance reports `MemoryPoolOutOfMemoryError`, lower `node_batch_rows`
rather than `node_workers`: in-flight transaction state is roughly
`workers x batch_rows x 3 entities`, and shrinking the batch keeps latency hiding intact.

---

## 10. Verify and finish

```bash
~/dlt/rust/target/release/dlt --config dlt-aura.toml verify
~/dlt/rust/target/release/dlt --config dlt-aura.toml finalize --create-indexes
```

Expected:

```
Customer            1,000,000
ProductGroup           10,000
Summary         1,000,000,000
```

```cypher
MATCH (s:Summary) WHERE NOT (:Customer)-[:HAS_SUMMARY]->(s) RETURN count(s);  // 0
MATCH (s:Summary) WHERE NOT (s)-[:FOR_PRODUCT_GROUP]->() RETURN count(s);     // 0
```

`finalize` indexes `Customer(customerId)` and `ProductGroup(productId)` only. `Summary`
is deliberately left unindexed — it is reached by traversing from its Customer, and it is
1e9 of the 1.00101e9 nodes.

---

## 11. Interruptions

Everything is resumable. Re-run the same command:

```bash
~/dlt/rust/target/release/dlt --config dlt-aura.toml load-nodes
```

Committed batches are skipped; batches of unknown fate are resolved against the Neo4j
ledger rather than guessed at. Nothing that committed is ever replayed.

- **Aura restart / network blip** — waited out automatically for up to 60 minutes
  without consuming the retry budget, including at connection time.
- **EC2 stop/start** — fine, as long as the EBS volume persists. Re-run the command.
- **Instance terminated with the volume** — the run state is gone. A plain re-run would
  then replay everything and duplicate. Either keep the volume, or set
  `recover_from_ledger = true` *before* starting, which makes the Neo4j ledger the
  durable record instead.

---

## 12. Teardown

```bash
# keep the volume if you may resume
aws ec2 terminate-instances --region "$REGION" --instance-ids <id>
aws s3 rm s3://my-dlt-staging/cpg/ --recursive
```

---

## Checklist

- [ ] EC2 region matches the Aura region
- [ ] ≥100 GB EBS (gp3), persistent — not instance store
- [ ] Outbound TCP 7687 allowed
- [ ] EC2 IP added to the Aura allowlist, if one is configured
- [ ] Aura provisioned for **~250 GB** of storage (store ~165 GB + logs + headroom)
- [ ] `dlt doctor` passes **before** the long run
- [ ] `cp.csv` left as CSV, not converted
- [ ] Running under `tmux`
- [ ] `NEO4J_AUTH` from the environment, never in `dlt-aura.toml`

---

## What has not been tested

The loader, bridge mode, exactly-once recovery and this config structure are all verified
against a local Neo4j 2026.09 Enterprise. **Aura itself, this EC2 path, and the full 1e9
volume are not.** Step 6 is cheap insurance against the ordinary connection problems —
allowlist, credentials, TLS — before committing to a multi-hour run.
