#!/usr/bin/env python3
"""Kosongkan antrian SQLite lokal gateway (tabel buffer)..

Menghapus semua baris yang belum terkirim. File database tetap ada, jadi
gateway yang sedang berjalan masih bisa menulis paket baru setelah ini.

Usage:
    python3 buffer_clear.py
    python3 buffer_clear.py --yes
    python3 buffer_clear.py --database /var/lib/lora-gateway/buffer.db --yes
    python3 buffer_clear.py --yes --vacuum
""" 

from __future__ import annotations

import argparse
import os
import sqlite3
import sys
from pathlib import Path


_GATEWAY_DIR = Path(__file__).resolve().parent
_ENV_PATH = _GATEWAY_DIR / ".env"


def load_dotenv(path: Path = _ENV_PATH) -> None:
    """Load KEY=VALUE pairs from .env (does not override existing variables)."""
    if not path.is_file():
        return

    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip("'").strip('"')
        if key and key not in os.environ:
            os.environ[key] = value


def resolve_database(explicit: str | None) -> Path:
    """Pick the buffer path: CLI, then LORA_BUFFER_DB, then gateway_buffer.db."""
    if explicit:
        path = Path(explicit)
    else:
        load_dotenv()
        raw = os.environ.get("LORA_BUFFER_DB", "gateway_buffer.db").strip()
        path = Path(raw) if raw else Path("gateway_buffer.db")

    if not path.is_absolute():
        path = _GATEWAY_DIR / path
    return path


def confirm() -> bool:
    if not sys.stdin.isatty():
        raise SystemExit("Bukan terminal interaktif. Ulangi dengan --yes untuk menghapus.")
    answer = input("Ketik kosongkan untuk menghapus semua baris, atau Enter untuk batal: ")
    return answer.strip().lower() == "kosongkan"


def clear_buffer(path: Path, *, vacuum: bool) -> tuple[int, bool]:
    connection = sqlite3.connect(path, timeout=30.0)
    deleted = 0
    try:
        connection.execute("PRAGMA busy_timeout = 30000")
        names = [
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
            )
        ]
        if "buffer" not in names:
            listed = ", ".join(names) or "(tidak ada tabel)"
            raise SystemExit(f"Tabel buffer tidak ada. Tabel yang ditemukan: {listed}")

        connection.execute("BEGIN IMMEDIATE")
        deleted = int(connection.execute("SELECT COUNT(*) FROM buffer").fetchone()[0])
        connection.execute("DELETE FROM buffer")
        has_sequence = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_sequence'"
        ).fetchone()
        if has_sequence is not None:
            connection.execute("DELETE FROM sqlite_sequence WHERE name = 'buffer'")
        connection.commit()
    except sqlite3.OperationalError as exc:
        connection.rollback()
        message = str(exc).lower()
        if "locked" in message:
            raise SystemExit(
                "Database sedang dikunci gateway. "
                "Hentikan service dulu (sudo systemctl stop lora-gateway), lalu ulangi."
            ) from exc
        raise SystemExit(f"Gagal mengosongkan buffer: {exc}") from exc
    except sqlite3.Error as exc:
        connection.rollback()
        raise SystemExit(f"Gagal mengosongkan buffer: {exc}") from exc

    vacuumed = False
    if vacuum and deleted:
        try:
            connection.execute("VACUUM")
            vacuumed = True
        except sqlite3.OperationalError as exc:
            print(
                f"Baris sudah dihapus, tetapi VACUUM gagal ({exc}). "
                "File database belum mengecil. Hentikan gateway lalu ulangi dengan --vacuum.",
                file=sys.stderr,
            )
    connection.close()
    return deleted, vacuumed


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Hapus semua baris antrian SQLite gateway (tabel buffer)."
    )
    parser.add_argument(
        "--database",
        help="Path file SQLite. Default: LORA_BUFFER_DB di gateway/.env, atau gateway_buffer.db",
    )
    parser.add_argument(
        "--yes",
        action="store_true",
        help="Hapus tanpa konfirmasi.",
    )
    parser.add_argument(
        "--vacuum",
        action="store_true",
        help="Kecilkan file database setelah hapus. Butuh gateway tidak sedang memegang database.",
    )
    args = parser.parse_args()

    path = resolve_database(args.database)
    if not path.is_file():
        raise SystemExit(f"Database tidak ditemukan: {path}")

    preview = sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True, timeout=5.0)
    try:
        row = preview.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'buffer'"
        ).fetchone()
        if row is None:
            raise SystemExit(f"Tabel buffer tidak ada di {path}")
        count = int(preview.execute("SELECT COUNT(*) FROM buffer").fetchone()[0])
    except sqlite3.Error as exc:
        raise SystemExit(f"Gagal membaca database: {exc}") from exc
    finally:
        preview.close()

    print(f"Database : {path}")
    print(f"Baris    : {count}")
    if count == 0:
        print("Buffer sudah kosong.")
        return

    if not args.yes and not confirm():
        print("Dibatalkan.")
        return

    deleted, vacuumed = clear_buffer(path, vacuum=args.vacuum)
    print(f"Dihapus  : {deleted} baris")
    if vacuumed:
        print("File database sudah di-vacuum.")
    print("Buffer kosong. Paket baru dari gateway tetap akan masuk jika service masih jalan.")


if __name__ == "__main__":
    try:
        main()
    except BrokenPipeError:
        sys.exit(0)
    except KeyboardInterrupt:
        print("\nDibatalkan.", file=sys.stderr)
        sys.exit(130)
