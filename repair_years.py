"""Drop affiliation years outside 1800-2026 and rebuild migration tables."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb

OUT = Path(r"E:\talent-migration-data")
LOCAL = Path(__file__).resolve().parent
STATUS = LOCAL / "status.json"
BUCKETS = 64
MIN_YEAR = 1800
MAX_YEAR = 2026


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("PRAGMA threads=4")
    con.execute("PRAGMA memory_limit='3GB'")
    tmp = OUT / "tmp"
    tmp.mkdir(exist_ok=True)
    con.execute(f"PRAGMA temp_directory='{tmp.as_posix()}'")
    return con


def main() -> None:
    con = connect()
    year_dir = OUT / "author_year"
    move_dir = OUT / "moves"
    author_dir = OUT / "authors_parts"
    stays_glob = (OUT / "stays" / "*.parquet").as_posix()

    bad_authors = OUT / "bad_year_authors.parquet"
    con.execute(
        f"""
        COPY (
          SELECT DISTINCT author_id
          FROM read_parquet('{(OUT / "authors.parquet").as_posix()}')
          WHERE first_year < {MIN_YEAR} OR last_year > {MAX_YEAR}
        ) TO '{bad_authors.as_posix()}' (FORMAT PARQUET)
        """
    )
    n_bad = con.execute(f"SELECT count(*) FROM read_parquet('{bad_authors.as_posix()}')").fetchone()[0]
    print(f"authors with invalid years {n_bad}", flush=True)

    bad_stays = OUT / "bad_year_stays.parquet"
    con.execute(
        f"""
        COPY (
          SELECT s.*
          FROM read_parquet('{stays_glob}') s
          JOIN read_parquet('{bad_authors.as_posix()}') b USING (author_id)
          WHERE s.year BETWEEN {MIN_YEAR} AND {MAX_YEAR}
        ) TO '{bad_stays.as_posix()}' (FORMAT PARQUET)
        """
    )
    print("bad-year author stays extracted", flush=True)

    for bucket in range(BUCKETS):
        year_path = year_dir / f"bucket_{bucket:02d}.parquet"
        move_path = move_dir / f"bucket_{bucket:02d}.parquet"
        author_path = author_dir / f"bucket_{bucket:02d}.parquet"
        year_tmp = year_path.with_suffix(".parquet.tmp")
        move_tmp = move_path.with_suffix(".parquet.tmp")
        author_tmp = author_path.with_suffix(".parquet.tmp")

        con.execute(
            f"""
            COPY (
              SELECT * FROM read_parquet('{year_path.as_posix()}')
              WHERE year BETWEEN {MIN_YEAR} AND {MAX_YEAR}
            ) TO '{year_tmp.as_posix()}' (FORMAT PARQUET)
            """
        )
        year_tmp.replace(year_path)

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
                FROM read_parquet('{year_path.as_posix()}')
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
            ) TO '{move_tmp.as_posix()}' (FORMAT PARQUET)
            """
        )
        move_tmp.replace(move_path)

        con.execute(
            f"""
            COPY (
              SELECT
                a.author_id,
                a.display_name,
                CASE
                  WHEN b.author_id IS NULL THEN a.first_year
                  ELSE s.first_year
                END AS first_year,
                CASE
                  WHEN b.author_id IS NULL THEN a.last_year
                  ELSE s.last_year
                END AS last_year,
                CASE
                  WHEN b.author_id IS NULL THEN a.years_observed
                  ELSE s.years_observed
                END AS years_observed,
                CASE
                  WHEN b.author_id IS NULL THEN a.n_countries
                  ELSE s.n_countries
                END AS n_countries,
                CASE
                  WHEN b.author_id IS NULL THEN a.n_institutions
                  ELSE s.n_institutions
                END AS n_institutions,
                CASE
                  WHEN b.author_id IS NULL THEN a.first_country
                  ELSE s.first_country
                END AS first_country,
                CASE
                  WHEN b.author_id IS NULL THEN a.last_country
                  ELSE s.last_country
                END AS last_country,
                coalesce(m.n_country_moves, 0) AS n_country_moves,
                coalesce(m.n_institution_moves, 0) AS n_institution_moves
              FROM read_parquet('{author_path.as_posix()}') a
              LEFT JOIN read_parquet('{bad_authors.as_posix()}') b USING (author_id)
              LEFT JOIN (
                SELECT
                  author_id,
                  min(year) AS first_year,
                  max(year) AS last_year,
                  count(DISTINCT year) AS years_observed,
                  count(DISTINCT country) AS n_countries,
                  count(DISTINCT institution_id) AS n_institutions,
                  arg_min(country, year) AS first_country,
                  arg_max(country, year) AS last_country
                FROM read_parquet('{bad_stays.as_posix()}')
                GROUP BY author_id
              ) s USING (author_id)
              LEFT JOIN (
                SELECT
                  author_id,
                  count(*) FILTER (WHERE move_type = 'country') AS n_country_moves,
                  count(*) FILTER (WHERE move_type = 'institution') AS n_institution_moves
                FROM read_parquet('{move_path.as_posix()}')
                GROUP BY author_id
              ) m USING (author_id)
              WHERE b.author_id IS NULL OR s.author_id IS NOT NULL
            ) TO '{author_tmp.as_posix()}' (FORMAT PARQUET)
            """
        )
        author_tmp.replace(author_path)
        print(f"repaired bucket {bucket + 1}/{BUCKETS}", flush=True)

    year_glob = (year_dir / "*.parquet").as_posix()
    move_glob = (move_dir / "*.parquet").as_posix()
    author_glob = (author_dir / "*.parquet").as_posix()
    con.execute(f"CREATE OR REPLACE VIEW author_year AS SELECT * FROM read_parquet('{year_glob}')")
    con.execute(f"CREATE OR REPLACE VIEW moves AS SELECT * FROM read_parquet('{move_glob}')")
    con.execute(f"CREATE OR REPLACE VIEW authors AS SELECT * FROM read_parquet('{author_glob}')")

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
    n_movers = con.execute("SELECT count(*) FROM authors WHERE n_country_moves > 0").fetchone()[0]
    n_country_moves = con.execute("SELECT count(*) FROM moves WHERE move_type = 'country'").fetchone()[0]
    n_inst_moves = con.execute("SELECT count(*) FROM moves WHERE move_type = 'institution'").fetchone()[0]
    n_flows = con.execute("SELECT count(*) FROM country_flows").fetchone()[0]
    n_stays = con.execute(
        f"SELECT count(*) FROM read_parquet('{stays_glob}') WHERE year BETWEEN {MIN_YEAR} AND {MAX_YEAR}"
    ).fetchone()[0]
    year_span = con.execute("SELECT min(year), max(year) FROM author_year").fetchone()
    move_gap = con.execute("SELECT max(gap_years) FROM moves WHERE move_type = 'country'").fetchone()[0]

    con.execute(f"COPY authors TO '{(OUT / 'authors.parquet').as_posix()}' (FORMAT PARQUET)")
    con.execute(
        f"COPY (SELECT * FROM moves WHERE move_type = 'country') TO '{(OUT / 'country_moves.parquet').as_posix()}' (FORMAT PARQUET)"
    )
    con.execute(f"COPY country_flows TO '{(OUT / 'country_flows.csv').as_posix()}' (HEADER, DELIMITER ',')")
    con.execute(f"COPY country_stock TO '{(OUT / 'country_stock.csv').as_posix()}' (HEADER, DELIMITER ',')")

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
        "authors_in_snapshot": 101066311,
        "authors_with_affiliation": n_authors,
        "authors_with_country_move": n_movers,
        "country_moves": n_country_moves,
        "institution_moves": n_inst_moves,
        "country_flow_rows": n_flows,
        "stays": n_stays,
        "year_min": year_span[0],
        "year_max": year_span[1],
        "max_country_move_gap_years": move_gap,
        "min_authors_required": 1_000_000,
        "full_tables": str(OUT),
    }
    STATUS.write_text(json.dumps(status, indent=2), encoding="utf-8")
    (OUT / "status.json").write_text(json.dumps(status, indent=2), encoding="utf-8")
    print(json.dumps(status, indent=2), flush=True)
    if n_authors < 1_000_000:
        raise SystemExit("author coverage below 1,000,000")
    if year_span[0] < MIN_YEAR or year_span[1] > MAX_YEAR:
        raise SystemExit("year range still invalid")


if __name__ == "__main__":
    main()
