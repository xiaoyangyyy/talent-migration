"""Add author, institution, and career fields to the migration tables."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

RAW = Path(r"E:\talent-migration-data\authors")
OUT = Path(r"E:\talent-migration-data")
LOCAL = Path(__file__).resolve().parent
STATUS = LOCAL / "status.json"
BUCKETS = 64
MIN_YEAR = 1800
MAX_YEAR = 2026


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("PRAGMA threads=1")
    con.execute("PRAGMA memory_limit='1500MB'")
    tmp = OUT / "tmp"
    tmp.mkdir(exist_ok=True)
    con.execute(f"PRAGMA temp_directory='{tmp.as_posix()}'")
    con.execute("PRAGMA preserve_insertion_order=false")
    return con


def copy_sql(con: duckdb.DuckDBPyConnection, sql: str, dest: Path) -> None:
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    if tmp.exists():
        tmp.unlink()
    dest.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"COPY ({sql}) TO '{tmp.as_posix()}' (FORMAT PARQUET)")
    tmp.replace(dest)


def strip_prefix(value: str | None, prefix: str) -> str | None:
    if not value:
        return None
    return value.removeprefix(prefix) or None


def first_pub_year(counts) -> int | None:
    years = []
    for item in counts or []:
        if not item:
            continue
        year = item.get("year")
        works = item.get("works_count") or 0
        if works > 0 and year is not None and MIN_YEAR <= int(year) <= MAX_YEAR:
            years.append(int(year))
    return min(years) if years else None


def topic_field(topic: dict | None, key: str) -> str | None:
    if not topic:
        return None
    if key == "id":
        return topic.get("id")
    if key == "display_name":
        return topic.get("display_name")
    nested = topic.get(key) or {}
    return nested.get("display_name")


def write_table(rows: list[dict], dest: Path, schema: pa.Schema) -> None:
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    if tmp.exists():
        tmp.unlink()
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(table, tmp)
    tmp.replace(dest)


PROFILE_SCHEMA = pa.schema(
    [
        ("author_id", pa.string()),
        ("display_name", pa.string()),
        ("orcid", pa.string()),
        ("works_count", pa.int32()),
        ("cited_by_count", pa.int32()),
        ("h_index", pa.int32()),
        ("i10_index", pa.int32()),
        ("top_topic_id", pa.string()),
        ("top_topic", pa.string()),
        ("top_subfield", pa.string()),
        ("top_field", pa.string()),
        ("top_domain", pa.string()),
        ("first_pub_year", pa.int32()),
    ]
)
INST_SCHEMA = pa.schema(
    [
        ("institution_id", pa.string()),
        ("institution", pa.string()),
        ("country", pa.string()),
        ("ror", pa.string()),
        ("institution_type", pa.string()),
    ]
)


def extract_one_file(src: Path, profile_dest: Path, inst_dest: Path) -> None:
    need_profile = not (profile_dest.exists() and profile_dest.stat().st_size > 0)
    need_inst = not (inst_dest.exists() and inst_dest.stat().st_size > 0)
    if not need_profile and not need_inst:
        return
    profiles: list[dict] = []
    institutions: dict[str, dict] = {}
    parquet = pq.ParquetFile(src)
    columns = [
        "id",
        "display_name",
        "orcid",
        "works_count",
        "cited_by_count",
        "summary_stats",
        "topics",
        "counts_by_year",
        "affiliations",
    ]
    for batch in parquet.iter_batches(batch_size=8000, columns=columns):
        for row in batch.to_pylist():
            if need_profile:
                stats = row.get("summary_stats") or {}
                topics = row.get("topics") or []
                top = topics[0] if topics else None
                profiles.append(
                    {
                        "author_id": strip_prefix(row.get("id"), "https://openalex.org/"),
                        "display_name": row.get("display_name"),
                        "orcid": strip_prefix(row.get("orcid"), "https://orcid.org/"),
                        "works_count": row.get("works_count"),
                        "cited_by_count": row.get("cited_by_count"),
                        "h_index": stats.get("h_index"),
                        "i10_index": stats.get("i10_index"),
                        "top_topic_id": topic_field(top, "id"),
                        "top_topic": topic_field(top, "display_name"),
                        "top_subfield": topic_field(top, "subfield"),
                        "top_field": topic_field(top, "field"),
                        "top_domain": topic_field(top, "domain"),
                        "first_pub_year": first_pub_year(row.get("counts_by_year")),
                    }
                )
            if need_inst:
                for aff in row.get("affiliations") or []:
                    inst = (aff or {}).get("institution") or {}
                    inst_id = strip_prefix(inst.get("id"), "https://openalex.org/")
                    if not inst_id or inst_id in institutions:
                        continue
                    institutions[inst_id] = {
                        "institution_id": inst_id,
                        "institution": inst.get("display_name"),
                        "country": inst.get("country_code"),
                        "ror": inst.get("ror"),
                        "institution_type": inst.get("type"),
                    }
    if need_profile:
        write_table(profiles, profile_dest, PROFILE_SCHEMA)
    if need_inst:
        write_table(list(institutions.values()), inst_dest, INST_SCHEMA)


def extract_raw(con: duckdb.DuckDBPyConnection, files: list[Path]) -> duckdb.DuckDBPyConnection:
    profile_dir = OUT / "profile_parts"
    inst_dir = OUT / "institution_parts"
    profile_dir.mkdir(exist_ok=True)
    inst_dir.mkdir(exist_ok=True)
    for idx, src in enumerate(files):
        extract_one_file(
            src,
            profile_dir / f"file_{idx:04d}.parquet",
            inst_dir / f"file_{idx:04d}.parquet",
        )
        if (idx + 1) % 10 == 0 or idx + 1 == len(files):
            print(f"extract {idx + 1}/{len(files)}", flush=True)
    return con


def build_lookups(con: duckdb.DuckDBPyConnection) -> None:
    inst_glob = (OUT / "institution_parts" / "*.parquet").as_posix()
    copy_sql(
        con,
        f"""
        SELECT
          institution_id,
          any_value(institution) AS institution,
          any_value(country) AS country,
          any_value(ror) AS ror,
          any_value(institution_type) AS institution_type
        FROM read_parquet('{inst_glob}')
        GROUP BY institution_id
        """,
        OUT / "institutions.parquet",
    )
    print("institutions ready", flush=True)

    profile_glob = (OUT / "profile_parts" / "*.parquet").as_posix()
    profile_bucket_dir = OUT / "profile_buckets"
    if profile_bucket_dir.exists():
        for old in profile_bucket_dir.rglob("*.parquet"):
            old.unlink()
    profile_bucket_dir.mkdir(exist_ok=True)
    con.execute(
        f"""
        COPY (
          SELECT *, hash(author_id) % {BUCKETS} AS bucket
          FROM read_parquet('{profile_glob}')
        ) TO '{profile_bucket_dir.as_posix()}' (FORMAT PARQUET, PARTITION_BY (bucket))
        """
    )
    print("profiles bucketed", flush=True)

    stays_glob = (OUT / "stays" / "*.parquet").as_posix()
    country_obs_dir = OUT / "country_obs"
    if country_obs_dir.exists():
        for old in country_obs_dir.rglob("*.parquet"):
            old.unlink()
    country_obs_dir.mkdir(exist_ok=True)
    con.execute(
        f"""
        COPY (
          SELECT
            author_id,
            country,
            year,
            hash(author_id) % {BUCKETS} AS bucket
          FROM read_parquet('{stays_glob}')
          WHERE year BETWEEN {MIN_YEAR} AND {MAX_YEAR}
        ) TO '{country_obs_dir.as_posix()}' (FORMAT PARQUET, PARTITION_BY (bucket))
        """
    )
    first_dir = OUT / "country_first"
    first_dir.mkdir(exist_ok=True)
    for bucket in range(BUCKETS):
        obs = (country_obs_dir / f"bucket={bucket}" / "*.parquet").as_posix()
        copy_sql(
            con,
            f"""
            SELECT author_id, country, min(year) AS first_year
            FROM read_parquet('{obs}')
            GROUP BY author_id, country
            """,
            first_dir / f"bucket_{bucket:02d}.parquet",
        )
        print(f"country first {bucket + 1}/{BUCKETS}", flush=True)


def enrich_buckets(con: duckdb.DuckDBPyConnection) -> None:
    author_out = OUT / "authors_enriched_parts"
    country_out = OUT / "country_moves_parts"
    inst_move_out = OUT / "institution_moves_parts"
    for folder in (author_out, country_out, inst_move_out):
        folder.mkdir(exist_ok=True)

    institutions = (OUT / "institutions.parquet").as_posix()
    for bucket in range(BUCKETS):
        authors_in = (OUT / "authors_parts" / f"bucket_{bucket:02d}.parquet").as_posix()
        moves_in = (OUT / "moves" / f"bucket_{bucket:02d}.parquet").as_posix()
        profiles = (OUT / "profile_buckets" / f"bucket={bucket}" / "*.parquet").as_posix()
        firsts = (OUT / "country_first" / f"bucket_{bucket:02d}.parquet").as_posix()

        copy_sql(
            con,
            f"""
            SELECT
              a.*,
              p.orcid,
              p.works_count,
              p.cited_by_count,
              p.h_index,
              p.i10_index,
              p.top_topic_id,
              p.top_topic,
              p.top_subfield,
              p.top_field,
              p.top_domain,
              p.first_pub_year,
              coalesce(p.first_pub_year, a.first_year) AS career_start_year
            FROM read_parquet('{authors_in}') a
            LEFT JOIN read_parquet('{profiles}') p USING (author_id)
            """,
            author_out / f"bucket_{bucket:02d}.parquet",
        )
        copy_sql(
            con,
            f"""
            SELECT
              m.author_id,
              a.display_name,
              a.orcid,
              m.from_year,
              m.to_year,
              m.gap_years,
              m.to_year - a.career_start_year AS academic_age,
              m.from_country,
              m.to_country,
              coalesce(f.first_year < m.to_year, false) AS is_return,
              m.from_institution_id,
              m.from_institution,
              fi.institution_type AS from_institution_type,
              fi.ror AS from_ror,
              m.to_institution_id,
              m.to_institution,
              ti.institution_type AS to_institution_type,
              ti.ror AS to_ror,
              a.works_count,
              a.cited_by_count,
              a.h_index,
              a.top_topic,
              a.top_subfield,
              a.top_field,
              a.top_domain,
              m.move_type
            FROM read_parquet('{moves_in}') m
            LEFT JOIN read_parquet('{(author_out / f"bucket_{bucket:02d}.parquet").as_posix()}') a
              USING (author_id)
            LEFT JOIN read_parquet('{institutions}') fi
              ON m.from_institution_id = fi.institution_id
            LEFT JOIN read_parquet('{institutions}') ti
              ON m.to_institution_id = ti.institution_id
            LEFT JOIN read_parquet('{firsts}') f
              ON m.author_id = f.author_id AND m.to_country = f.country
            WHERE m.move_type = 'country'
            """,
            country_out / f"bucket_{bucket:02d}.parquet",
        )
        copy_sql(
            con,
            f"""
            SELECT
              m.author_id,
              a.display_name,
              a.orcid,
              m.from_year,
              m.to_year,
              m.gap_years,
              m.to_year - a.career_start_year AS academic_age,
              m.from_country AS country,
              m.from_institution_id,
              m.from_institution,
              fi.institution_type AS from_institution_type,
              fi.ror AS from_ror,
              m.to_institution_id,
              m.to_institution,
              ti.institution_type AS to_institution_type,
              ti.ror AS to_ror,
              a.works_count,
              a.cited_by_count,
              a.h_index,
              a.top_topic,
              a.top_subfield,
              a.top_field,
              a.top_domain,
              m.move_type
            FROM read_parquet('{moves_in}') m
            LEFT JOIN read_parquet('{(author_out / f"bucket_{bucket:02d}.parquet").as_posix()}') a
              USING (author_id)
            LEFT JOIN read_parquet('{institutions}') fi
              ON m.from_institution_id = fi.institution_id
            LEFT JOIN read_parquet('{institutions}') ti
              ON m.to_institution_id = ti.institution_id
            WHERE m.move_type = 'institution'
            """,
            inst_move_out / f"bucket_{bucket:02d}.parquet",
        )
        print(f"enrich bucket {bucket + 1}/{BUCKETS}", flush=True)


def enrich_stays(con: duckdb.DuckDBPyConnection) -> None:
    dest_dir = OUT / "stays_enriched"
    dest_dir.mkdir(exist_ok=True)
    institutions = (OUT / "institutions.parquet").as_posix()
    files = sorted((OUT / "stays").glob("*.parquet"))
    for idx, src in enumerate(files):
        dest = dest_dir / src.name
        if dest.exists() and dest.stat().st_size > 0:
            continue
        copy_sql(
            con,
            f"""
            SELECT
              s.author_id,
              s.display_name,
              s.year,
              s.institution_id,
              s.institution,
              s.country,
              s.ror,
              i.institution_type
            FROM read_parquet('{src.as_posix()}') s
            LEFT JOIN read_parquet('{institutions}') i USING (institution_id)
            WHERE s.year BETWEEN {MIN_YEAR} AND {MAX_YEAR}
            """,
            dest,
        )
        if (idx + 1) % 10 == 0 or idx + 1 == len(files):
            print(f"stays enrich {idx + 1}/{len(files)}", flush=True)


def write_outputs(con: duckdb.DuckDBPyConnection) -> None:
    authors_glob = (OUT / "authors_enriched_parts" / "*.parquet").as_posix()
    country_glob = (OUT / "country_moves_parts" / "*.parquet").as_posix()
    inst_move_glob = (OUT / "institution_moves_parts" / "*.parquet").as_posix()
    stays_glob = (OUT / "stays_enriched" / "*.parquet").as_posix()
    year_glob = (OUT / "author_year" / "*.parquet").as_posix()

    con.execute(f"COPY (SELECT * FROM read_parquet('{authors_glob}')) TO '{(OUT / 'authors.parquet').as_posix()}' (FORMAT PARQUET)")
    con.execute(f"COPY (SELECT * FROM read_parquet('{country_glob}')) TO '{(OUT / 'country_moves.parquet').as_posix()}' (FORMAT PARQUET)")
    con.execute(f"COPY (SELECT * FROM read_parquet('{inst_move_glob}')) TO '{(OUT / 'institution_moves.parquet').as_posix()}' (FORMAT PARQUET)")
    con.execute(f"COPY (SELECT * FROM read_parquet('{stays_glob}')) TO '{(OUT / 'author_stays.parquet').as_posix()}' (FORMAT PARQUET)")
    con.execute(f"COPY (SELECT * FROM read_parquet('{year_glob}')) TO '{(OUT / 'author_year.parquet').as_posix()}' (FORMAT PARQUET)")

    con.execute(
        f"""
        COPY (
          SELECT
            from_institution_id,
            any_value(from_institution) AS from_institution,
            any_value(from_institution_type) AS from_institution_type,
            from_country,
            to_institution_id,
            any_value(to_institution) AS to_institution,
            any_value(to_institution_type) AS to_institution_type,
            to_country,
            to_year AS year,
            count(*) AS n_moves,
            count(DISTINCT author_id) AS n_authors
          FROM read_parquet('{country_glob}')
          WHERE from_institution_id IS NOT NULL AND to_institution_id IS NOT NULL
          GROUP BY from_institution_id, from_country, to_institution_id, to_country, to_year
        ) TO '{(OUT / "institution_flows.parquet").as_posix()}' (FORMAT PARQUET)
        """
    )
    con.execute(
        f"""
        COPY (
          SELECT
            from_country,
            to_country,
            to_year AS year,
            top_field,
            top_domain,
            count(*) AS n_moves,
            count(DISTINCT author_id) AS n_authors
          FROM read_parquet('{country_glob}')
          GROUP BY from_country, to_country, to_year, top_field, top_domain
        ) TO '{(OUT / "country_field_flows.csv").as_posix()}' (HEADER, DELIMITER ',')
        """
    )
    con.execute(
        f"""
        COPY (
          SELECT
            from_country,
            to_country,
            to_year AS year,
            count(*) AS n_moves,
            count(DISTINCT author_id) AS n_authors,
            count(*) FILTER (WHERE is_return) AS n_return_moves,
            median(academic_age) AS median_academic_age
          FROM read_parquet('{country_glob}')
          GROUP BY from_country, to_country, to_year
        ) TO '{(OUT / "country_flows.csv").as_posix()}' (HEADER, DELIMITER ',')
        """
    )

    n_authors = con.execute(f"SELECT count(*) FROM read_parquet('{authors_glob}')").fetchone()[0]
    n_orcid = con.execute(f"SELECT count(*) FROM read_parquet('{authors_glob}') WHERE orcid IS NOT NULL").fetchone()[0]
    n_field = con.execute(f"SELECT count(*) FROM read_parquet('{authors_glob}') WHERE top_field IS NOT NULL").fetchone()[0]
    n_moves = con.execute(f"SELECT count(*) FROM read_parquet('{country_glob}')").fetchone()[0]
    n_return = con.execute(f"SELECT count(*) FROM read_parquet('{country_glob}') WHERE is_return").fetchone()[0]
    n_inst_moves = con.execute(f"SELECT count(*) FROM read_parquet('{inst_move_glob}')").fetchone()[0]
    n_inst = con.execute(f"SELECT count(*) FROM read_parquet('{(OUT / 'institutions.parquet').as_posix()}')").fetchone()[0]
    n_inst_typed = con.execute(
        f"SELECT count(*) FROM read_parquet('{(OUT / 'institutions.parquet').as_posix()}') WHERE institution_type IS NOT NULL"
    ).fetchone()[0]
    n_flows = con.execute(f"SELECT count(*) FROM read_csv_auto('{(OUT / 'country_flows.csv').as_posix()}')").fetchone()[0]
    n_field_flows = con.execute(f"SELECT count(*) FROM read_csv_auto('{(OUT / 'country_field_flows.csv').as_posix()}')").fetchone()[0]
    n_inst_flows = con.execute(f"SELECT count(*) FROM read_parquet('{(OUT / 'institution_flows.parquet').as_posix()}')").fetchone()[0]
    n_stays = con.execute(f"SELECT count(*) FROM read_parquet('{stays_glob}')").fetchone()[0]

    sample_dir = LOCAL / "data"
    sample_dir.mkdir(exist_ok=True)
    con.execute(
        f"""
        COPY (
          SELECT * FROM read_csv_auto('{(OUT / "country_flows.csv").as_posix()}')
          ORDER BY n_authors DESC
        ) TO '{(sample_dir / "country_flows.csv").as_posix()}' (HEADER, DELIMITER ',')
        """
    )
    con.execute(
        f"""
        COPY (
          SELECT * FROM read_parquet('{authors_glob}')
          WHERE n_country_moves > 0
          ORDER BY n_country_moves DESC, author_id
          LIMIT 100000
        ) TO '{(sample_dir / "movers_sample.csv").as_posix()}' (HEADER, DELIMITER ',')
        """
    )
    con.execute(
        f"""
        COPY (
          SELECT * FROM read_parquet('{country_glob}')
          ORDER BY hash(author_id), to_year
          LIMIT 20000
        ) TO '{(sample_dir / "country_moves_sample.csv").as_posix()}' (HEADER, DELIMITER ',')
        """
    )

    status = json.loads(STATUS.read_text(encoding="utf-8")) if STATUS.exists() else {}
    status.update(
        {
            "authors_with_affiliation": n_authors,
            "authors_with_orcid": n_orcid,
            "authors_with_field": n_field,
            "country_moves": n_moves,
            "return_moves": n_return,
            "institution_moves": n_inst_moves,
            "institutions": n_inst,
            "institutions_with_type": n_inst_typed,
            "country_flow_rows": n_flows,
            "country_field_flow_rows": n_field_flows,
            "institution_flow_rows": n_inst_flows,
            "stays": n_stays,
            "enriched": True,
            "full_tables": str(OUT),
        }
    )
    STATUS.write_text(json.dumps(status, indent=2), encoding="utf-8")
    (OUT / "status.json").write_text(json.dumps(status, indent=2), encoding="utf-8")
    print(json.dumps(status, indent=2), flush=True)


def main() -> None:
    files = sorted(RAW.rglob("*.parquet"))
    if not files:
        raise SystemExit("no parquet files found")
    con = connect()
    print(f"parquet files {len(files)}", flush=True)
    con = extract_raw(con, files)
    build_lookups(con)
    enrich_buckets(con)
    enrich_stays(con)
    write_outputs(con)


if __name__ == "__main__":
    main()
