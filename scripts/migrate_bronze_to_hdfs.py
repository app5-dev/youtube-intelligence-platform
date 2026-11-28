
import argparse
import hashlib
import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4


SOURCE_ROOT = Path("data/bronze/youtube")
HDFS_ROOT = "/youtube/bronze"
COMPOSE_FILE = "infrastructure/hdfs/docker-compose.yml"
MANIFEST_PATH = Path("data/migrations/bronze_hdfs_manifest.json")


def docker(*args, check=True):
    result = subprocess.run(
        ["docker", "compose", "-f", COMPOSE_FILE, *args],
        capture_output=True,
        check=False,
    )

    if check and result.returncode != 0:
        raise RuntimeError(
            result.stderr.decode(errors="replace")
            or result.stdout.decode(errors="replace")
        )

    return result


def hdfs(*args, check=True):
    return docker(
        "exec", "-T", "namenode",
        "hdfs", "dfs", *args,
        check=check,
    )


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def remote_checksum(hdfs_path):
    result = hdfs("-cat", hdfs_path)
    return sha256_bytes(result.stdout)


def remote_exists(hdfs_path):
    result = hdfs("-test", "-e", hdfs_path, check=False)

    if result.returncode == 0:
        return True

    if result.returncode == 1:
        return False

    raise RuntimeError(
        result.stderr.decode(errors="replace")
    )


def migrate_file(source, apply):
    relative_key = source.relative_to(SOURCE_ROOT).as_posix()
    destination = f"{HDFS_ROOT}/{relative_key}"

    content = source.read_bytes()
    checksum = sha256_bytes(content)

    entry = {
        "source_path": source.as_posix(),
        "storage_key": relative_key,
        "hdfs_path": destination,
        "size_bytes": len(content),
        "sha256": checksum,
    }

    if remote_exists(destination):
        if remote_checksum(destination) != checksum:
            raise RuntimeError(
                f"CHECKSUM CONFLICT: {destination}"
            )

        entry["status"] = "VERIFIED_EXISTING"
        print(f"VERIFIED EXISTING: {relative_key}", flush=True)
        return entry

    if not apply:
        entry["status"] = "PENDING"
        print(f"WOULD COPY: {relative_key}", flush=True)
        return entry

    # Prepare destination directory.
    parent = destination.rsplit("/", 1)[0]
    hdfs("-mkdir", "-p", parent)

    identifier = uuid4().hex
    container_tmp = f"/tmp/bronze_migration_{identifier}.json"
    hdfs_tmp = f"{destination}.staging-{identifier}"

    try:
        # Windows -> NameNode container filesystem.
        docker(
            "cp",
            str(source),
            f"namenode:{container_tmp}",
        )

        # Container filesystem -> temporary HDFS file.
        hdfs("-put", container_tmp, hdfs_tmp)

        # Verify the temporary HDFS file.
        if remote_checksum(hdfs_tmp) != checksum:
            raise RuntimeError(
                f"UPLOAD CHECKSUM MISMATCH: {relative_key}"
            )

        # Never silently overwrite a final destination.
        if remote_exists(destination):
            raise RuntimeError(
                f"Destination appeared during migration: {destination}"
            )

        # Publish the verified file.
        hdfs("-mv", hdfs_tmp, destination)

        # Verify the published destination.
        if remote_checksum(destination) != checksum:
            raise RuntimeError(
                f"FINAL CHECKSUM MISMATCH: {relative_key}"
            )

        entry["status"] = "MIGRATED"
        print(f"MIGRATED: {relative_key}", flush=True)

    finally:
        # Remove temporary files without touching final data.
        docker(
            "exec", "-T", "namenode",
            "rm", "-f", container_tmp,
            check=False,
        )
        hdfs("-rm", "-f", hdfs_tmp, check=False)

    return entry


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    if not SOURCE_ROOT.is_dir():
        raise RuntimeError(
            f"Missing Bronze source: {SOURCE_ROOT}"
        )

    files = sorted(
        p for p in SOURCE_ROOT.rglob("*")
        if p.is_file()
    )

    print("========== BRONZE TO HDFS MIGRATION ==========")
    print("Mode:", "APPLY" if args.apply else "DRY RUN")
    print("Source files:", len(files))

    if not files:
        raise RuntimeError("Bronze directory is empty")

    # Ensure HDFS is reachable before processing files.
    hdfs("-ls", "/")

    entries = []

    try:
        for index, source in enumerate(files, start=1):
            print(
                f"[{index}/{len(files)}] {source.name}",
                flush=True,
            )
            entries.append(migrate_file(source, args.apply))

    finally:
        # A partial manifest is useful after an interruption.
        manifest = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "mode": "APPLY" if args.apply else "DRY_RUN",
            "source_root": SOURCE_ROOT.as_posix(),
            "hdfs_root": HDFS_ROOT,
            "files": entries,
        }

        MANIFEST_PATH.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        MANIFEST_PATH.write_text(
            json.dumps(manifest, indent=2),
            encoding="utf-8",
        )

        print("Manifest:", MANIFEST_PATH)

    print("Processed successfully:", len(entries))
    print("Bronze migration execution completed.")


if __name__ == "__main__":
    main()
