#!/usr/bin/env python3
import sys
import csv
import argparse

parser = argparse.ArgumentParser()
parser.add_argument("--mode", choices=["department", "event_type", "late"], required=True)
args = parser.parse_args()

reader = csv.DictReader(sys.stdin)

for row in reader:
    if args.mode == "department":
        if row["event_type"] == "check-in":
            print(f'{row["department"]}\t1')

    elif args.mode == "event_type":
        print(f'{row["event_type"]}\t1')

    elif args.mode == "late":
        if row["event_type"] == "check-in" and row["event_time"] > "2026-11-10T08:15:00Z":
            print(
                f'{row["student_id"]}\t'
                f'{row["department"]}\t'
                f'{row["event_time"]}'
            )
