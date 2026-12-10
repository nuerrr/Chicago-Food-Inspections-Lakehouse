"""Stream the source CSV and print an independent check of this snapshot's evidence.

Run: python scripts/profile_snapshot.py ../export.csv
Use notebook 05 for Silver and Gold output. This script expects the original
full export to have unique positive IDs, known outcomes, and valid U.S. dates.
"""
import argparse
from collections import Counter
import csv
from datetime import date, datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
import re

DECISIONS = {"pass", "fail", "pass w/ conditions"}
KNOWN_OUTCOMES = DECISIONS | {"no entry", "not ready", "out of business", "business not located"}
RULE_CHANGE = date(2018, 7, 1)


def pct(total, count):
    return (Decimal(100) * total / count).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def with_codes(text):
    codes = set()
    for item in re.split(r"\|(?=\s*\d{1,3}\s*\.)", text):
        match = re.match(r"^\s*(\d{1,3})\s*\.", item)
        if match and int(match[1]) > 0:
            codes.add(int(match[1]))
    return codes


def profile(path):
    ids = set()
    licenses = set()
    counts = Counter()
    blanks = Counter()
    monthly = Counter()
    risks = Counter()
    recent_codes = Counter()
    batch_sizes = Counter()
    min_date, max_date = date.max, date.min
    with path.open(encoding="utf-8-sig", newline="") as handle:
        records = csv.DictReader(handle, strict=True)
        print("Source header:", records.fieldnames)
        for row in records:
            if None in row or None in row.values():
                raise ValueError(f"Unexpected field count near physical line {records.line_num}.")
            cells = {name: value.strip() for name, value in row.items()}
            blanks.update(name for name, value in cells.items() if not value)
            day = datetime.strptime(cells["Inspection Date"], "%m/%d/%Y").date()
            inspection_id = int(cells["Inspection ID"])
            outcome = " ".join(cells["Results"].lower().split())
            if inspection_id <= 0 or inspection_id in ids or outcome not in KNOWN_OUTCOMES:
                raise ValueError(f"Raw snapshot assumptions failed near line {records.line_num}; use notebook 03.")
            ids.add(inspection_id)
            min_date, max_date = min(min_date, day), max(max_date, day)
            counts[outcome] += 1
            batch = 1 if day < RULE_CHANGE else 2 if day < date(2022, 1, 1) else 3
            batch_sizes[batch] += 1
            license_number = cells["License #"]
            if license_number.isascii() and license_number.isdecimal() and int(license_number) > 0:
                licenses.add(int(license_number))
            if cells["Violations"]:
                counts["violation_text"] += 1
            if day >= RULE_CHANGE and outcome in DECISIONS:
                month = day.replace(day=1)
                monthly[month, outcome] += 1
                risks[cells["Risk"], outcome] += 1
                recent_codes.update((code, outcome) for code in with_codes(cells["Violations"]))

    print("Bytes:", path.stat().st_size, "rows:", len(ids), "date range:", min_date, max_date)
    print("Batch sizes:", sorted(batch_sizes.items()))
    print("Blank fields:", blanks)
    print("Outcomes:", counts)
    print("Distinct positive licenses:", len(licenses))
    minimum_month, maximum_month = min_date.replace(day=1), max_date.replace(day=1)
    month_stats = []
    for month in sorted({key[0] for key in monthly}):
        decisions = sum(monthly[month, outcome] for outcome in DECISIONS)
        if minimum_month < month < maximum_month and decisions >= 100:
            failures = monthly[month, "fail"]
            month_stats.append((pct(failures, decisions), month, failures, decisions))
    print("E1 highest and lowest (rate, month, failures, decisions):",
          min(month_stats, key=lambda row: (-row[0], row[1])),
          min(month_stats, key=lambda row: (row[0], -row[1].toordinal())))
    print("E2 (risk, failures, decisions, rate):")
    for risk in ("Risk 1 (High)", "Risk 2 (Medium)", "Risk 3 (Low)"):
        failures = risks[risk, "fail"]
        decisions = sum(risks[risk, outcome] for outcome in DECISIONS)
        print(risk, failures, decisions, pct(failures, decisions))
    fails = sum(n for (_, outcome), n in monthly.items() if outcome == "fail")
    other = sum(n for (_, outcome), n in monthly.items() if outcome != "fail")
    contrasts = []
    for code in {key[0] for key in recent_codes}:
        fail_with_code = recent_codes[code, "fail"]
        if fail_with_code >= 20:
            other_with_code = sum(recent_codes[code, outcome] for outcome in ("pass", "pass w/ conditions"))
            fail_rate, other_rate = pct(fail_with_code, fails), pct(other_with_code, other)
            contrasts.append((fail_rate - other_rate, code, fail_with_code, other_with_code, fail_rate, other_rate))
    print("E3 (gap, code, with code among failures, with code among others, both rates):")
    print("Denominators:", fails, other)
    for row in sorted(contrasts, key=lambda row: (-row[0], row[1]))[:10]:
        print(*row)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path, help="Path to the original City of Chicago export")
    profile(parser.parse_args().csv)
