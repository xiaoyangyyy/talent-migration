"""Download the OpenAlex authors Parquet snapshot to E:."""

from __future__ import annotations

import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from urllib.request import Request, urlopen

MANIFEST_URL = "https://openalex.s3.amazonaws.com/data/parquet/authors/manifest.json"
OUT = Path(r"E:\talent-migration-data\authors")
STATE = Path(r"E:\talent-migration-data\download_state.json")
WORKERS = 6
UA = "talent-migration/0.1"


def fetch_json(url: str):
    req = Request(url, headers={"User-Agent": UA})
    with urlopen(req, timeout=120) as resp:
        return json.loads(resp.read())


def https_url(s3_url: str) -> str:
    return s3_url.replace("s3://openalex/", "https://openalex.s3.amazonaws.com/")


def local_path(s3_url: str) -> Path:
    rel = s3_url.split("/authors/", 1)[1]
    return OUT / rel


def download_one(item: dict) -> tuple[str, str, int]:
    url = https_url(item["url"])
    dest = local_path(item["url"])
    expected = int(item["meta"]["content_length"])
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size == expected:
        return item["url"], "skip", expected
    tmp = dest.with_suffix(dest.suffix + ".part")
    existing = tmp.stat().st_size if tmp.exists() else 0
    headers = {"User-Agent": UA}
    if existing:
        headers["Range"] = f"bytes={existing}-"
    req = Request(url, headers=headers)
    with urlopen(req, timeout=300) as resp:
        mode = "ab" if existing and resp.status == 206 else "wb"
        if mode == "wb":
            existing = 0
        with tmp.open(mode) as f:
            while True:
                chunk = resp.read(1024 * 1024)
                if not chunk:
                    break
                f.write(chunk)
    size = tmp.stat().st_size
    if size != expected:
        raise RuntimeError(f"size mismatch {dest.name}: {size} != {expected}")
    tmp.replace(dest)
    return item["url"], "ok", size


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    manifest = fetch_json(MANIFEST_URL)
    (OUT / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    files = manifest["files"]
    print(f"manifest {manifest['date']} files={len(files)} records={manifest['record_count']}", flush=True)
    done = 0
    skipped = 0
    bytes_done = 0
    failed = []
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futs = {pool.submit(download_one, item): item for item in files}
        for fut in as_completed(futs):
            item = futs[fut]
            try:
                url, status, size = fut.result()
            except Exception as exc:
                failed.append({"url": item["url"], "error": str(exc)})
                print(f"FAIL {item['url']}: {exc}", flush=True)
                continue
            done += 1
            bytes_done += size
            if status == "skip":
                skipped += 1
            if done % 10 == 0 or done == len(files):
                print(
                    f"download {done}/{len(files)} skip={skipped} gb={bytes_done/1e9:.2f} fail={len(failed)}",
                    flush=True,
                )
                STATE.write_text(
                    json.dumps(
                        {
                            "done": done,
                            "total": len(files),
                            "skipped": skipped,
                            "bytes": bytes_done,
                            "failed": failed,
                            "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                        },
                        indent=2,
                    ),
                    encoding="utf-8",
                )
    if failed:
        print(f"retrying {len(failed)} failed files", flush=True)
        still = []
        for row in failed:
            item = next(x for x in files if x["url"] == row["url"])
            try:
                download_one(item)
            except Exception as exc:
                still.append({"url": item["url"], "error": str(exc)})
        failed = still
    STATE.write_text(
        json.dumps(
            {
                "done": len(files) - len(failed),
                "total": len(files),
                "failed": failed,
                "complete": not failed,
                "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    if failed:
        print(f"incomplete, failed={len(failed)}", flush=True)
        sys.exit(1)
    print("download complete", flush=True)


if __name__ == "__main__":
    main()
