//! Synthetic data generator for the patient-journey model (../PLAN.md §7, Model 2).
//!
//! Deliberately generates the two shapes the scheduler has to tell apart:
//!   * an *owned* spine  — FIRST_ENCOUNTER / NEXT / LAST_ENCOUNTER, confined to one
//!     patient, so it can be grouped by owner and loaded with zero contention.
//!     These are emitted as the *chain* input format (../INPUT-FORMATS.md): the
//!     encounter rows carry an owner and a `seq`, and the three relationship
//!     types are derived by the loader rather than written here. That is not a
//!     saving, it is the only form that works incrementally — the edge into an
//!     existing chain's tail references a node ETL has never seen;
//!   * a *shared-facing* type — HAS_DIAGNOSIS, pointing at a small dimension with a
//!     deliberately skewed degree distribution so some diagnoses are supernodes.
//!
//! Output is deterministic (fixed-seed xorshift) so runs are reproducible.

use anyhow::{Context, Result};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn writer(dir: &Path, name: &str) -> Result<BufWriter<File>> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let p = dir.join(name);
    Ok(BufWriter::new(
        File::create(&p).with_context(|| format!("creating {}", p.display()))?,
    ))
}

pub fn generate(out: &Path, patients: usize, encounters: usize, diagnoses: usize) -> Result<()> {
    let mut rng = Rng::new(0x5EED_1234_ABCD_0001);

    let providers = 25usize.max(diagnoses / 4);

    // --- dimension nodes ---------------------------------------------------
    let mut w = writer(&out.join("diagnosis"), "diagnosis-0000.jsonl")?;
    for d in 0..diagnoses {
        writeln!(
            w,
            r#"{{"nodeKey":"D-{d:05}","label":"Diagnosis","properties":{{"code":"ICD-{d:05}","description":"Diagnosis {d}"}}}}"#
        )?;
    }
    w.flush()?;

    let mut w = writer(&out.join("provider"), "provider-0000.jsonl")?;
    for p in 0..providers {
        writeln!(
            w,
            r#"{{"nodeKey":"V-{p:05}","label":"Provider","properties":{{"name":"Provider {p}","specialty":"S{}"}}}}"#,
            p % 7
        )?;
    }
    w.flush()?;

    // --- patients and their encounter chains -------------------------------
    let mut wp = writer(&out.join("patient"), "patient-0000.jsonl")?;
    let mut we = writer(&out.join("encounter"), "encounter-0000.jsonl")?;
    let mut w_diag = writer(&out.join("rel_has_diagnosis"), "part-0000.jsonl")?;
    let mut w_prov = writer(&out.join("rel_has_provider"), "part-0000.jsonl")?;

    let mut n_rels = 0usize;

    for p in 0..patients {
        let pk = format!("P-{p:07}");

        // Roughly 1 in 5 patients omits riskScore, to exercise sparse properties.
        let risk = if p % 5 == 0 {
            String::new()
        } else {
            format!(r#","riskScore":{}.{}"#, rng.below(9), rng.below(99))
        };
        writeln!(
            wp,
            r#"{{"nodeKey":"{pk}","label":"Patient","additionalLabels":[],"properties":{{"mrn":"MRN{p:08}","birthYear":{}{risk}}}}}"#,
            1930 + rng.below(80)
        )?;

        // Vary chain length so owner bin-packing has something to do.
        let n_enc = 1 + rng.below(encounters.max(1) * 2);
        let mut prev: Option<String> = None;
        let mut first: Option<String> = None;

        for e in 0..n_enc {
            let ek = format!("E-{p:07}-{e:03}");
            // ownerKey is what makes owner-grouped scheduling possible without
            // rediscovering components (../PLAN.md §7 Layer 3 step 0).
            writeln!(
                we,
                r#"{{"nodeKey":"{ek}","label":"Encounter","ownerKey":"{pk}","properties":{{"seq":{e},"lengthOfStay":{}}}}}"#,
                1 + rng.below(14)
            )?;

            if first.is_none() {
                first = Some(ek.clone());
            }

            // Skewed diagnosis choice: squaring a uniform draw concentrates mass
            // on low indices, so D-00000 and friends become genuine supernodes.
            let n_d = 1 + rng.below(3);
            for k in 0..n_d {
                let u = rng.below(10_000) as f64 / 10_000.0;
                let d = ((u * u) * diagnoses as f64) as usize % diagnoses.max(1);
                writeln!(
                    w_diag,
                    r#"{{"startNode":"{ek}","endNode":"D-{d:05}","type":"HAS_DIAGNOSIS","properties":{{"primary":{}}}}}"#,
                    if k == 0 { "true" } else { "false" }
                )?;
                n_rels += 1;
            }

            let v = rng.below(providers.max(1));
            writeln!(
                w_prov,
                r#"{{"startNode":"{ek}","endNode":"V-{v:05}","type":"HAS_PROVIDER","properties":{{}}}}"#
            )?;
            n_rels += 1;

            prev = Some(ek);
        }

        // FIRST_ENCOUNTER / NEXT / LAST_ENCOUNTER are deliberately NOT written.
        // `seq` and `ownerKey` on the encounter rows already say everything they
        // would, and the loader derives them from exactly that.
        let _ = (&first, &prev);
    }

    for w in [&mut wp, &mut we, &mut w_diag, &mut w_prov] {
        w.flush()?;
    }

    let base = out.parent().unwrap_or(Path::new("."));
    write_model(base)?;
    write_config(base, out)?;

    tracing::info!(
        "generated {} patients, ~{} encounters, {} diagnoses, {} providers, ~{} relationships",
        patients,
        patients * encounters,
        diagnoses,
        providers,
        n_rels
    );
    tracing::info!("wrote {}/model.json and {}/dlt.toml", base.display(), base.display());
    Ok(())
}

fn write_model(base: &Path) -> Result<()> {
    let p = base.join("model.json");
    std::fs::write(
        &p,
        r#"{
  "nodes": [
    { "label": "Patient", "role": "root_entity",
      "rationale": "The only label the application looks up by key. Everything else is reached from here.",
      "consumption": { "access": [ { "pattern": "lookup", "by": "mrn" } ] },
      "properties": {
        "mrn":       { "type": "string", "required": true },
        "birthYear": { "type": "long" },
        "riskScore": { "type": "double" }
      }
    },
    { "label": "Encounter", "role": "pure_temporal",
      "owner": { "type": "FIRST_ENCOUNTER", "from": "Patient" },
      "rationale": "Append-only and ~100x the patient count. Never identified individually by the application -- only ever read as a run of a patient's chain -- so it is never indexed and never checked on load.",
      "consumption": {
        "arrival": "in_order",
        "access": [ { "pattern": "traverse", "from": "Patient", "via": "FIRST_ENCOUNTER|NEXT" } ]
      },
      "properties": {
        "seq":           { "type": "long" },
        "lengthOfStay":  { "type": "long" }
      }
    },
    { "label": "Diagnosis", "dimension": true, "role": "dimension",
      "rationale": "Small shared code set with a skewed inbound degree -- some codes are genuine supernodes.",
      "consumption": { "access": [ { "pattern": "lookup", "by": "code" } ] },
      "properties": { "code": { "type": "string" }, "description": { "type": "string" } } },
    { "label": "Provider", "dimension": true, "role": "dimension",
      "properties": { "name": { "type": "string" }, "specialty": { "type": "string" } } }
  ],

  "relationships": [
    { "type": "FIRST_ENCOUNTER", "startLabel": "Patient",   "endLabel": "Encounter",
      "shape": "chain", "cardinality": "unique_pair" },
    { "type": "LAST_ENCOUNTER",  "startLabel": "Patient",   "endLabel": "Encounter",
      "shape": "chain", "cardinality": "unique_pair" },
    { "type": "NEXT",            "startLabel": "Encounter", "endLabel": "Encounter",
      "shape": "chain", "cardinality": "unique_pair" },
    { "type": "HAS_DIAGNOSIS",   "startLabel": "Encounter", "endLabel": "Diagnosis",
      "shape": "hub_dimension", "hotSide": "end",
      "properties": { "primary": { "type": "boolean" } } },
    { "type": "HAS_PROVIDER",    "startLabel": "Encounter", "endLabel": "Provider",
      "shape": "hub_dimension", "hotSide": "end", "cardinality": "unique_pair" }
  ],

  "_comment": "FIRST_ENCOUNTER / LAST_ENCOUNTER / NEXT are declared here because they exist in the graph, but they are NOT fed as relationship rows -- see [nodes.chain] in dlt.toml. They are derived from each encounter's ownerKey and seq. ../INPUT-FORMATS.md explains why that is the only form that works incrementally."
}
"#,
    )
    .with_context(|| format!("writing {}", p.display()))?;
    Ok(())
}

fn write_config(base: &Path, out: &Path) -> Result<()> {
    let p = base.join("dlt.toml");
    if p.exists() {
        return Ok(()); // never clobber a config the user may have edited
    }
    let d = out
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "data".into());
    let body = format!(
        r#"[run]
name  = "day0-test"
model = "model.json"

[neo4j]
uri      = "neo4j://localhost:7687"
database = "neo4j"
auth_env = "NEO4J_AUTH"          # export NEO4J_AUTH=neo4j:yourpassword

[concurrency]
node_workers = 8
rel_workers  = 4

[batching]
node_batch_rows = 2000
rel_batch_rows  = 1000

[storage]
control_db   = "state/control.sqlite"
id_map       = "state/idmap.tsv"
resolved_dir = "state/resolved"

[safety]
ledger          = true
on_dangling_rel = "reject"
max_retries     = 5

# `nodeKey` is an ETL-generated surrogate used only to drive this load; it is not
# written to the graph (store_key defaults to false). `pk_field` names the real
# primary key inside `properties` — the one the application indexes and queries.
# It is unused for the initial load and required for incremental loads.

[[nodes]]
label    = "Patient"
files    = ["{d}/patient/*.jsonl"]
pk_field = "mrn"
# Make the surrogate a deterministic function of the real key so an incremental
# load can turn "P-0000042" back into something the database can be searched on.
surrogate_template = "P-{{mrn}}"

# The encounter timeline. No rel_next / rel_first_encounter / rel_last_encounter
# feeds exist: [nodes.chain] tells the loader to derive all three from each
# row's ownerKey and seq. See ../INPUT-FORMATS.md -- on an incremental load this
# is not a convenience, it is the only form that works, because the edge into an
# existing chain's tail references a node ETL has never seen.
[[nodes]]
label       = "Encounter"
files       = ["{d}/encounter/*.jsonl"]
owner_field = "ownerKey"

[nodes.chain]
order_by = "seq"
next     = "NEXT"
first    = "FIRST_ENCOUNTER"
latest   = "LAST_ENCOUNTER"

[[nodes]]
label    = "Diagnosis"
files    = ["{d}/diagnosis/*.jsonl"]
pk_field = "code"

[[nodes]]
label    = "Provider"
files    = ["{d}/provider/*.jsonl"]
pk_field = "name"

[[relationships]]
type  = "HAS_DIAGNOSIS"
files = ["{d}/rel_has_diagnosis/*.jsonl"]

[[relationships]]
type  = "HAS_PROVIDER"
files = ["{d}/rel_has_provider/*.jsonl"]
"#
    );
    std::fs::write(&p, body).with_context(|| format!("writing {}", p.display()))?;
    Ok(())
}
