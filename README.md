# Claims pipeline on Databricks

A medical claims pipeline on Databricks Free Edition. It does two things:

1. Loads claim files through bronze, silver and gold tables, with data quality rules, a quarantine table and a reconciliation check.
2. Uses an LLM (`ai_query`) to turn free-text claim notes into columns, then measures how often the model is right and whether it makes things up.

The claims come from Kaggle's "Medical Cost Personal Datasets". The claim IDs, the claim notes and three bad rows are synthetic. There is no real patient data.

## How it fits together

```mermaid
flowchart LR
  F[Claims CSV files] --> B[bronze_claims]
  N[Claim notes JSONL] --> BN[bronze_claim_notes]
  B --> S[silver_claims]
  B --> Q[quarantine_claims]
  BN --> SN[silver_claim_notes]
  S --> G[gold_charges_by_segment]
  B --> R[reconciliation_claims]
  S --> R
  Q --> R
  SN -->|ai_query| E[note_extractions]
  E --> V[note_extraction_eval]
  S -->|true values| V
```

| Layer | What it does |
|---|---|
| Bronze | Keeps every row as it arrived, with its source file and load time |
| Silver | Fixes types and drops rows that break a quality rule |
| Quarantine | Keeps the dropped rows, with the rule each one failed |
| Gold | Claim count, average charges and average BMI by region and smoker status |
| Reconciliation | Checks that silver plus quarantine equals bronze, in claims and dollars, by region |

## Results

**Pipeline:** 1,341 claims landed, 1,338 reached silver and 3 were quarantined. Counts and total charges match in all four regions.

**Note extraction** (Llama 3.3 70B, 80 notes):

| Kind of note | Notes | Age correct | Smoker correct |
|---|---|---|---|
| Both facts stated | 68 | 68 | 68 |
| Smoking implied ("quit smoking years ago") | 4 | 4 | 4 |
| Vague age ("early 60s") | 4 | 1 | 4 |
| Smoking not mentioned | 4 | 4 | 3 |
| **All notes** | **80** | **77 (96.3%)** | **79 (98.8%)** |

Both fields were correct on 76 of 80 notes (95%).

**What this shows:** 8 of the 80 notes leave out the exact age or the smoking status on purpose, to test whether the model makes things up. It was right on all 72 clear notes. On the 8 unclear ones the prompt asked for null, but the model guessed every time, and all 4 misses are there. The other 4 guesses happened to be right, so the 95% hides part of the problem. A fixed output schema guarantees the format, not the truth.

## Files

| File | Purpose |
|---|---|
| `prepare_data.py` | Runs locally. Splits the claims, adds the bad rows, and writes the notes and answer key |
| `00_setup.sql` | Creates the schema for the pipeline's tables |
| `01_ingest_bronze.py` | Creates the volume and folders. Also loads bronze with Auto Loader in PySpark, separately from the pipeline |
| `02_pipeline.sql` | The declarative pipeline, bronze to gold |
| `02_check_quality.sql` | Checks row counts, quarantine, reconciliation and expectation results |
| `03_extract_notes.sql` | Extracts fields from the notes and scores them |

## Run it

1. Download `insurance.csv` from Kaggle, then run:
   ```
   python3 prepare_data.py insurance.csv
   ```
2. In Databricks, create a Git folder from this repo and run `00_setup`.
3. Run the first two code cells of `01_ingest_bronze` to create the volume and folders.
4. Upload the files from `out/` to `/Volumes/workspace/claims/raw/`:
   - `claims_part_*.csv` to `landing/claims/`
   - `claim_notes.jsonl` to `landing/notes/`
   - `notes_answer_key.csv` to `eval/` (create this folder; keep the answers out of `landing/`)
5. Create an ETL pipeline with `02_pipeline.sql` as its only source file, and run it.
6. Run `02_check_quality`, then `03_extract_notes`.

The rest of `01_ingest_bronze` is optional. The pipeline reads the same files on its own.

## Limits and next steps

- The notes are synthetic, there are only 80, and each hard group has 4. Real clinical notes would be harder.
- The visit reason is extracted but not scored. It needs fixed categories or agreed rules first.
- Vague notes should be scored separately, so that a correct null counts as correct.
- To reduce guessing: ask the model to quote the words behind each value, and return null if there are none.
- The quality rules are written twice, in silver and in quarantine. Reconciliation flags it if they drift apart.
