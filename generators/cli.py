"""CLI entrypoint for batch synthetic banking dataset generation."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from config.logging import configure_logging, get_logger
from config.settings import get_settings
from database.session import atomic_session, build_engine, init_schema, make_session_factory
from generators.engine import BankingDataGenerator
from generators.profiles import ProfileName, resolve_profile

logger = get_logger("generators.cli")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m generators.cli",
        description="Generate deterministic synthetic banking datasets and optionally seed OLTP DB.",
    )
    parser.add_argument(
        "--profile",
        choices=["development", "small", "medium", "large", "stress"],
        default=None,
        help="Named dataset scale profile.",
    )
    parser.add_argument(
        "--transactions",
        type=int,
        default=None,
        help="Target transaction count (e.g. 10000, 1000000).",
    )
    parser.add_argument("--seed", type=int, default=42, help="Deterministic PRNG seed.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Destination directory for generated files.",
    )
    parser.add_argument(
        "--format",
        choices=["parquet", "jsonl"],
        default="parquet",
        help="Output file format.",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=50_000,
        help="Bounded-memory flush chunk size.",
    )
    parser.add_argument(
        "--seed-db",
        action="store_true",
        help="Also seed operational SQL database (PostgreSQL or SQLite).",
    )
    parser.add_argument(
        "--no-anomalies",
        action="store_true",
        help="Disable synthetic anomaly stream generation.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    settings = get_settings()
    configure_logging(settings.log_level)

    profile_name: ProfileName | None = args.profile
    profile = resolve_profile(profile=profile_name, transactions=args.transactions)
    out_dir = args.output_dir or (
        settings.sample_data_path
        if profile.transactions <= 10_000
        else Path("data/generated") / f"tx_{profile.transactions}"
    )

    generator = BankingDataGenerator(profile=profile, seed=args.seed)
    manifest = generator.generate_to_files(
        output_dir=out_dir,
        chunk_size=args.chunk_size,
        inject_anomalies=not args.no_anomalies,
        file_format=args.format,
    )

    if args.seed_db:
        engine = build_engine(settings=settings)
        init_schema(engine)
        sf = make_session_factory(engine)
        with atomic_session(sf) as session:
            db_counts = generator.seed_database(
                session, max_transactions=min(profile.transactions, 50_000)
            )
        manifest["db_seeded_counts"] = db_counts

    logger.info("generation_completed", **manifest)
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
