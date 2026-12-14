"""Day 1 data prep for the claims pipeline. Runs locally; standard library only.

Input:  insurance.csv from Kaggle's "Medical Cost Personal Datasets"
        (columns: age, sex, bmi, children, smoker, region, charges).

Output (in --out, default ./out):
  claims_part_1.csv .. claims_part_N.csv   structured rows with a claim_id; upload one at a time
  claim_notes.jsonl                         {"claim_id", "note_text"} -- SYNTHETIC notes, for ai_query
  notes_answer_key.csv                      which notes were made hard on purpose, and how
                                            (keep this out of the LLM's input; it's for Day 3 analysis)

The last CSV part also carries a few planted bad rows (charges <= 0, missing age)
for the Day 2 expectations to drop.

Usage:
  python3 prepare_data.py insurance.csv --out out --parts 4 --notes 80 --hard-pct 0.15
"""

import argparse
import csv
import json
import random
from pathlib import Path

REASONS = [
    "follow-up for chest pain",
    "annual physical",
    "lower back pain",
    "persistent cough",
    "type 2 diabetes management",
    "sprained ankle",
    "hypertension check",
    "knee pain after a fall",
    "shortness of breath on exertion",
    "routine blood work",
    "migraine",
    "skin rash",
]
MONTHS = ["January", "February", "March", "April", "May", "June",
          "July", "August", "September", "October", "November", "December"]


def age_text(age, blurred, rng):
    if blurred:
        decade = (age // 10) * 10
        return rng.choice([f"in their {decade}s", f"approximately {decade}-something",
                           f"{'early' if age % 10 < 5 else 'late'} {decade}s"])
    return rng.choice([f"{age}", f"age {age}", f"{age} years old", f"{age}yo"])


def smoker_text(smoker, mode, rng):
    """mode: 'plain', 'indirect' or 'omitted'."""
    if mode == "omitted":
        return None
    if mode == "indirect":
        return rng.choice(["pack-a-day habit", "smokes on breaks at work"]) if smoker \
            else rng.choice(["quit smoking years ago", "former smoker, stopped long ago"])
    return rng.choice(["smoker", "current smoker", "tobacco use: yes"]) if smoker \
        else rng.choice(["non-smoker", "denies tobacco use", "tobacco use: no"])


def make_note(row, hard_type, rng):
    age = int(row["age"])
    smoker = row["smoker"].strip().lower() == "yes"
    a = age_text(age, hard_type == "age_blurred", rng)
    mode = {"smoker_omitted": "omitted", "smoker_indirect": "indirect"}.get(hard_type, "plain")
    s = smoker_text(smoker, mode, rng)
    reason = rng.choice(REASONS)
    prior = rng.choice(["", f" Prior claim in {rng.choice(MONTHS)}.", " No prior claims on file."])

    templates = [
        "Patient, {a}{s_comma}, {reason}.{prior}",
        "Pt {a}{s_comma}. Seen for {reason}.{prior}",
        "Member presents for {reason}. Patient is {a}.{s_sentence}{prior}",
    ]
    t = rng.choice(templates)
    return t.format(
        a=a, reason=reason, prior=prior,
        s_comma=f", {s}" if s else "",
        s_sentence=f" {s[0].upper() + s[1:]}." if s else "",
    )


def main():
    p = argparse.ArgumentParser()
    p.add_argument("csv_path")
    p.add_argument("--out", default="out")
    p.add_argument("--parts", type=int, default=4)
    p.add_argument("--notes", type=int, default=80)
    p.add_argument("--hard-pct", type=float, default=0.15)
    p.add_argument("--seed", type=int, default=42)
    args = p.parse_args()

    rng = random.Random(args.seed)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    with open(args.csv_path, newline="") as f:
        rows = list(csv.DictReader(f))
    fields = ["claim_id"] + list(rows[0].keys())
    for i, r in enumerate(rows, start=1):
        r["claim_id"] = f"CLM-{i:05d}"

    # Structured rows, split into parts. Bad rows go in the last part so they arrive late.
    bad = [
        {**rows[0], "claim_id": "CLM-BAD-01", "charges": "-125.50"},
        {**rows[1], "claim_id": "CLM-BAD-02", "charges": "0"},
        {**rows[2], "claim_id": "CLM-BAD-03", "age": ""},
    ]
    size = -(-len(rows) // args.parts)  # ceiling division
    for n in range(args.parts):
        chunk = rows[n * size:(n + 1) * size]
        if n == args.parts - 1:
            chunk = chunk + bad
        with open(out / f"claims_part_{n + 1}.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields)
            w.writeheader()
            w.writerows(chunk)

    # Notes for a sample of rows; a fraction made hard on purpose.
    sample = rng.sample(rows, args.notes)
    n_hard = round(args.notes * args.hard_pct)
    hard_types = ["age_blurred", "smoker_omitted", "smoker_indirect"]
    # Round-robin over the hard rows so each hard type gets an even share.
    hard_of = {r["claim_id"]: hard_types[i % len(hard_types)]
               for i, r in enumerate(rng.sample(sample, n_hard))}

    with open(out / "claim_notes.jsonl", "w") as nf, \
         open(out / "notes_answer_key.csv", "w", newline="") as kf:
        kw = csv.writer(kf)
        kw.writerow(["claim_id", "true_age", "true_smoker", "hard_type"])
        for r in sample:
            hard_type = hard_of.get(r["claim_id"], "plain")
            nf.write(json.dumps({"claim_id": r["claim_id"],
                                 "note_text": make_note(r, hard_type, rng)}) + "\n")
            kw.writerow([r["claim_id"], r["age"], r["smoker"], hard_type])

    print(f"{len(rows)} rows -> {args.parts} parts in {out}/ (+{len(bad)} bad rows in the last part)")
    print(f"{args.notes} notes, {n_hard} hard on purpose -> claim_notes.jsonl, notes_answer_key.csv")


if __name__ == "__main__":
    main()
