"""CLI script to backfill commands_usage from cleaned_chat_history."""

from __future__ import annotations

import argparse

from src.models.data.command_backfill import REGISTERED_COMMANDS, backfill_commands_usage
from src.models.db.db import DB


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Backfill commands_usage from cleaned_chat_history.")
    parser.add_argument("--dry-run", action="store_true", help="Report what would change without modifying the database.")
    parser.add_argument(
        "--fix-shifted-timestamps",
        action="store_true",
        help="Repair legacy +1h/+2h shifted timestamps in existing commands_usage rows.",
    )
    parser.add_argument(
        "--normalize-aliases",
        action="store_true",
        help="Normalize legacy command alias names (e.g. relationshipgraph -> relgraph) in commands_usage.",
    )
    parser.add_argument(
        "--no-enrich-existing",
        action="store_true",
        help="Skip populating NULL params and thread_id on matched existing commands_usage rows.",
    )
    parser.add_argument("--tolerance", type=int, default=10, help="Timestamp matching tolerance in seconds (default: 10).")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    db = DB()
    summary = backfill_commands_usage(
        db,
        known_commands=REGISTERED_COMMANDS,
        dry_run=args.dry_run,
        fix_shifted_timestamps=args.fix_shifted_timestamps,
        normalize_aliases=args.normalize_aliases,
        enrich_existing=not args.no_enrich_existing,
        tolerance_seconds=args.tolerance,
    )

    mode = "DRY RUN" if args.dry_run else "APPLIED"
    print(f"[{mode}] commands_usage backfill summary:")
    print(f"  chat_commands_found:   {summary.chat_commands_found}")
    print(f"  skipped_unknown:       {summary.skipped_unknown}")
    print(f"  skipped_other_bot:     {summary.skipped_other_bot}")
    print(f"  skipped_duplicates:    {summary.skipped_duplicates}")
    print(f"  shifted_rows_found:    {summary.shifted_rows_found}")
    print(f"  shifted_rows_fixed:    {summary.shifted_rows_fixed}")
    print(f"  alias_rows_found:        {summary.alias_rows_found}")
    print(f"  alias_rows_normalized:   {summary.alias_rows_normalized}")
    print(f"  existing_rows_to_enrich: {summary.existing_rows_to_enrich}")
    print(f"  existing_rows_enriched:  {summary.existing_rows_enriched}")
    print(f"  rows_to_insert:          {summary.rows_to_insert}")
    print(f"  rows_inserted:           {summary.rows_inserted}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
