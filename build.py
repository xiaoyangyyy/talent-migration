"""Build scientist affiliation histories and migration tables from the authors snapshot."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb

RAW = Path(r"E:\talent-migration-data\authors")
OUT = Path(r"E:\talent-migration-data")
STAYS_DIR = OUT / "stays"
LOCAL = Path(__file__).resolve().parent
STATUS = LOCAL / "status.json"
MIN_AUTHORS = 1_000_000
BATCH = 8


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(OUT / "migration.duckdb"))
    con.execute("PRAGMA threads=4")
    con.execute("PRAGMA memory_limit='3GB'")
    tmp = OUT / "tmp"
    tmp.mkdir(exist_ok=True)
    con.execute(f"PRAGMA temp_directory='{tmp.as_posix()}'")
    return con


def extract_one(con: duckdb.DuckDBPyConnection, src: Path, dest: Path) -> None:
    tmp = dest.with_suffix(".parquet.tmp")
    if tmp.exists():
        tmp.unlink()
    con.execute(
        f"""
        COPY (
          SELECT
            regexp_replace(a.id, '^https://openalex.org/', '') AS author_id,
            a.display_name,
            CAST(y.year AS INTEGER) AS year,
            regexp_replace(aff.institution.id, '^https://openalex.org/', '') AS institution_id,
            aff.institution.display_name AS institution,
            aff.institution.country_code AS country,
            aff.institution.ror AS ror
          FROM read_parquet('{src.as_posix()}') a,
          UNNEST(a.affiliations) AS t(aff),
          UNNEST(aff.years) AS y(year)
          WHERE aff.institution.country_code IS NOT NULL
            AND aff.institution.id IS NOT NULL
            AND CAST(y.year AS INTEGER) BETWEEN 1800 AND 2026
        ) TO '{tmp.as_posix()}' (FORMAT PARQUET)
        """
    )
    tmp.replace(dest)


def extract_stays(con: duckdb.DuckDBPyConnection, files: list[Path]) -> None:
    STAYS_DIR.mkdir(parents=True, exist_ok=True)
    # Keep completed 8-file batches from the first pass: part_0000..part_0055 cover files 0..447.
    covered = 0
    for i in range(0, len(files), BATCH):
        part = STAYS_DIR / f"part_{i // BATCH:04d}.parquet"
        if part.exists() and part.stat().st_size > 0:
            covered = i + BATCH
        else:
            break
    print(f"resume stays from file {covered}/{len(files)}", flush=True)
    for idx, src in enumerate(files):
        if idx < covered:
            continue
        dest = STAYS_DIR / f"file_{idx:04d}.parquet"
        if dest.exists() and dest.stat().st_size > 0:
            continue
        extract_one(con, src, dest)
        if (idx + 1) % 5 == 0 or idx + 1 == len(files):
            print(f"stays file {idx + 1}/{len(files)}", flush=True)


def main() -> None:
    files = sorted(RAW.rglob("*.parquet"))
    if not files:
        raise SystemExit("no parquet files found")
    OUT.mkdir(parents=True, exist_ok=True)
    db = OUT / "migration.duckdb"
    if db.exists():
        db.unlink()
    con = connect()
    print(f"parquet files {len(files)}", flush=True)
    extract_stays(con, files)

    stays_glob = (STAYS_DIR / "*.parquet").as_posix()
    n_stays = con.execute(f"SELECT count(*) FROM read_parquet('{stays_glob}')").fetchone()[0]
    n_aff_authors = con.execute(
        f"SELECT count(DISTINCT author_id) FROM read_parquet('{stays_glob}')"
    ).fetchone()[0]
    print(f"stays {n_stays} authors_with_affiliation {n_aff_authors}", flush=True)
    if n_aff_authors < MIN_AUTHORS:
        raise SystemExit(f"only {n_aff_authors} authors with affiliations, need {MIN_AUTHORS}")

    year_dir = OUT / "author_year"
    move_dir = OUT / "moves"
    author_dir = OUT / "authors_parts"
    for folder in (year_dir, move_dir, author_dir):
        folder.mkdir(exist_ok=True)
        for old in folder.glob("*.parquet"):
            old.unlink()

    buckets = 64
    stay_bucket_dir = OUT / "stays_buckets"
    stay_bucket_dir.mkdir(exist_ok=True)
    for old in stay_bucket_dir.glob("*.parquet"):
        old.unlink()
    con.execute(
        f"""
        COPY (
          SELECT *, hash(author_id) % {buckets} AS bucket
          FROM read_parquet('{stays_glob}')
          WHERE year BETWEEN 1800 AND 2026
        ) TO '{stay_bucket_dir.as_posix()}' (FORMAT PARQUET, PARTITION_BY (bucket))
        """
    )
    print("stays partitioned", flush=True)

    for bucket in range(buckets):
        year_out = year_dir / f"bucket_{bucket:02d}.parquet"
        move_out = move_dir / f"bucket_{bucket:02d}.parquet"
        author_out = author_dir / f"bucket_{bucket:02d}.parquet"
        bucket_glob = (stay_bucket_dir / f"bucket={bucket}" / "*.parquet").as_posix()
        con.execute(
            f"""
            COPY (
              SELECT
                author_id,
                year,
                count(DISTINCT country) AS n_countries,
                count(DISTINCT institution_id) AS n_institutions,
                CASE WHEN count(DISTINCT country) = 1 THEN min(country) END AS country,
                CASE WHEN count(DISTINCT institution_id) = 1 THEN min(institution_id) END AS institution_id,
                CASE WHEN count(DISTINCT institution_id) = 1 THEN min(institution) END AS institution
              FROM read_parquet('{bucket_glob}')
              GROUP BY author_id, year
            ) TO '{year_out.as_posix()}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
              SELECT
                author_id,
                year AS from_year,
                next_year AS to_year,
                next_year - year AS gap_years,
                country AS from_country,
                next_country AS to_country,
                institution_id AS from_institution_id,
                institution AS from_institution,
                next_institution_id AS to_institution_id,
                next_institution AS to_institution,
                CASE
                  WHEN country <> next_country THEN 'country'
                  WHEN institution_id IS NOT NULL
                   AND next_institution_id IS NOT NULL
                   AND institution_id <> next_institution_id THEN 'institution'
                  ELSE NULL
                END AS move_type
              FROM (
                SELECT
                  author_id,
                  year,
                  country,
                  institution_id,
                  institution,
                  lead(year) OVER w AS next_year,
                  lead(country) OVER w AS next_country,
                  lead(institution_id) OVER w AS next_institution_id,
                  lead(institution) OVER w AS next_institution
                FROM read_parquet('{year_out.as_posix()}')
                WHERE n_countries = 1
                WINDOW w AS (PARTITION BY author_id ORDER BY year)
              )
              WHERE next_year IS NOT NULL
                AND (
                  country <> next_country
                  OR (
                    institution_id IS NOT NULL
                    AND next_institution_id IS NOT NULL
                    AND institution_id <> next_institution_id
                  )
                )
            ) TO '{move_out.as_posix()}' (FORMAT PARQUET)
            """
        )
        con.execute(
            f"""
            COPY (
              SELECT
                s.author_id,
                any_value(s.display_name) AS display_name,
                min(s.year) AS first_year,
                max(s.year) AS last_year,
                count(DISTINCT s.year) AS years_observed,
                count(DISTINCT s.country) AS n_countries,
                count(DISTINCT s.institution_id) AS n_institutions,
                arg_min(s.country, s.year) AS first_country,
                arg_max(s.country, s.year) AS last_country,
                coalesce(m.n_country_moves, 0) AS n_country_moves,
                coalesce(m.n_institution_moves, 0) AS n_institution_moves
              FROM read_parquet('{bucket_glob}') s
              LEFT JOIN (
                SELECT
                  author_id,
                  count(*) FILTER (WHERE move_type = 'country') AS n_country_moves,
                  count(*) FILTER (WHERE move_type = 'institution') AS n_institution_moves
                FROM read_parquet('{move_out.as_posix()}')
                GROUP BY author_id
              ) m USING (author_id)
              GROUP BY s.author_id, m.n_country_moves, m.n_institution_moves
            ) TO '{author_out.as_posix()}' (FORMAT PARQUET)
            """
        )
        print(f"bucket {bucket + 1}/{buckets}", flush=True)

    year_glob = (year_dir / "*.parquet").as_posix()
    move_glob = (move_dir / "*.parquet").as_posix()
    author_glob = (author_dir / "*.parquet").as_posix()
    con.execute(f"CREATE OR REPLACE VIEW author_year AS SELECT * FROM read_parquet('{year_glob}')")
    con.execute(f"CREATE OR REPLACE VIEW moves AS SELECT * FROM read_parquet('{move_glob}')")
    con.execute(f"CREATE OR REPLACE VIEW authors AS SELECT * FROM read_parquet('{author_glob}')")
    print("authors ready", flush=True)

    con.execute(
        """
        CREATE OR REPLACE TABLE country_flows AS
        SELECT
          from_country,
          to_country,
          to_year AS year,
          count(*) AS n_moves,
          count(DISTINCT author_id) AS n_authors
        FROM moves
        WHERE move_type = 'country'
        GROUP BY from_country, to_country, to_year
        """
    )
    con.execute(
        """
        CREATE OR REPLACE TABLE country_stock AS
        SELECT
          year,
          country,
          count(DISTINCT author_id) AS n_authors
        FROM author_year
        WHERE n_countries = 1
        GROUP BY year, country
        """
    )

    n_authors = con.execute("SELECT count(*) FROM authors").fetchone()[0]
    n_movers = con.execute(
        "SELECT count(*) FROM authors WHERE n_country_moves > 0"
    ).fetchone()[0]
    n_country_moves = con.execute(
        "SELECT count(*) FROM moves WHERE move_type = 'country'"
    ).fetchone()[0]
    n_inst_moves = con.execute(
        "SELECT count(*) FROM moves WHERE move_type = 'institution'"
    ).fetchone()[0]
    n_flows = con.execute("SELECT count(*) FROM country_flows").fetchone()[0]
    n_all = 101066311

    con.execute(
        f"COPY authors TO '{(OUT / 'authors.parquet').as_posix()}' (FORMAT PARQUET)"
    )
    con.execute(
        f"COPY (SELECT * FROM moves WHERE move_type = 'country') TO '{(OUT / 'country_moves.parquet').as_posix()}' (FORMAT PARQUET)"
    )
    con.execute(
        f"COPY country_flows TO '{(OUT / 'country_flows.csv').as_posix()}' (HEADER, DELIMITER ',')"
    )
    con.execute(
        f"COPY country_stock TO '{(OUT / 'country_stock.csv').as_posix()}' (HEADER, DELIMITER ',')"
    )

    sample_dir = LOCAL / "data"
    sample_dir.mkdir(exist_ok=True)
    con.execute(
        f"""
        COPY (
          SELECT * FROM country_flows
          ORDER BY n_authors DESC
        ) TO '{(sample_dir / 'country_flows.csv').as_posix()}' (HEADER, DELIMITER ',')
        """
    )
    con.execute(
        f"""
        COPY (
          SELECT * FROM authors
          WHERE n_country_moves > 0
          ORDER BY n_country_moves DESC, author_id
          LIMIT 100000
        ) TO '{(sample_dir / 'movers_sample.csv').as_posix()}' (HEADER, DELIMITER ',')
        """
    )

    status = {
        "snapshot_date": "2026-10-14",
        "authors_in_snapshot": n_all,
        "authors_with_affiliation": n_authors,
        "authors_with_country_move": n_movers,
        "country_moves": n_country_moves,
        "institution_moves": n_inst_moves,
        "country_flow_rows": n_flows,
        "stays": n_stays,
        "min_authors_required": MIN_AUTHORS,
        "full_tables": str(OUT),
    }
    STATUS.write_text(json.dumps(status, indent=2), encoding="utf-8")
    (OUT / "status.json").write_text(json.dumps(status, indent=2), encoding="utf-8")
    print(json.dumps(status, indent=2), flush=True)
    if n_authors < MIN_AUTHORS:
        raise SystemExit("author coverage below 1,000,000")


if __name__ == "__main__":
    main()
