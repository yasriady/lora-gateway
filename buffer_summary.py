#!/usr/bin/env python3
"""Ringkasan isi antrian SQLite lokal gateway (tabel buffer)..

Hanya membaca. Tidak mengirim, menghapus, atau mengubah baris.

Usage:
    python3 buffer_summary.py
    python3 buffer_summary.py --database /var/lib/lora-gateway/buffer.db
    python3 buffer_summary.py --recent 10
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import statistics
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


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


def format_bytes(size: int) -> str:
    if size < 1024:
        return f"{size} B"
    if size < 1024 * 1024:
        return f"{size / 1024:.1f} KiB"
    return f"{size / (1024 * 1024):.2f} MiB"


def parse_time(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def format_time(value: datetime | None) -> str:
    if value is None:
        return "-"
    return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def format_number(value: float | None, digits: int = 2) -> str:
    if value is None:
        return "-"
    return f"{value:.{digits}f}"


class _Stats:
    def __init__(self) -> None:
        self.values: list[float] = []

    def add(self, value: float) -> None:
        self.values.append(value)

    @property
    def count(self) -> int:
        return len(self.values)

    def min(self) -> float | None:
        return min(self.values) if self.values else None

    def max(self) -> float | None:
        return max(self.values) if self.values else None

    def avg(self) -> float | None:
        return statistics.fmean(self.values) if self.values else None


def open_readonly(path: Path) -> sqlite3.Connection:
    uri = path.resolve().as_uri() + "?mode=ro"
    return sqlite3.connect(uri, uri=True, timeout=5.0)


def table_names(connection: sqlite3.Connection) -> list[str]:
    rows = connection.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()
    return [str(row[0]) for row in rows]


def summarize(connection: sqlite3.Connection) -> dict[str, Any]:
    columns = [
        str(row[1])
        for row in connection.execute("PRAGMA table_info(buffer)").fetchall()
    ]
    if "id" not in columns or "payload" not in columns:
        raise SystemExit(
            "Tabel buffer tidak punya kolom id dan payload. "
            f"Kolom yang ada: {', '.join(columns) or '(tidak ada)'}"
        )

    total = int(connection.execute("SELECT COUNT(*) FROM buffer").fetchone()[0])
    bounds = connection.execute(
        "SELECT MIN(id), MAX(id), MIN(created_at), MAX(created_at) FROM buffer"
    ).fetchone()

    by_node: dict[str, dict[str, Any]] = defaultdict(
        lambda: {"count": 0, "seq_min": None, "seq_max": None, "last_ts": None, "rssi": _Stats()}
    )
    by_gateway: dict[str, int] = defaultdict(int)
    metrics: dict[str, _Stats] = defaultdict(_Stats)
    rssi = _Stats()
    snr = _Stats()
    battery = _Stats()
    invalid_json = 0
    missing_node = 0
    recent: list[dict[str, Any]] = []

    cursor = connection.execute(
        "SELECT id, created_at, payload FROM buffer ORDER BY id ASC"
    )
    for row_id, created_at, payload in cursor:
        created = parse_time(created_at)
        try:
            packet = json.loads(payload)
        except (TypeError, json.JSONDecodeError):
            invalid_json += 1
            packet = None

        if not isinstance(packet, dict):
            if packet is not None:
                invalid_json += 1
            recent.append(
                {
                    "id": int(row_id),
                    "created_at": created,
                    "node_id": None,
                    "gateway_id": None,
                    "seq": None,
                    "metrics": None,
                    "invalid": True,
                }
            )
            continue

        node_id = packet.get("node_id")
        node_key = node_id.strip() if isinstance(node_id, str) and node_id.strip() else "(tanpa node_id)"
        if node_key == "(tanpa node_id)":
            missing_node += 1

        gateway_id = packet.get("gateway_id")
        gateway_key = (
            gateway_id.strip()
            if isinstance(gateway_id, str) and gateway_id.strip()
            else "(tanpa gateway_id)"
        )
        by_gateway[gateway_key] += 1

        node = by_node[node_key]
        node["count"] += 1
        seq = packet.get("seq")
        if isinstance(seq, int) and not isinstance(seq, bool) and seq >= 1:
            if node["seq_min"] is None or seq < node["seq_min"]:
                node["seq_min"] = seq
            if node["seq_max"] is None or seq > node["seq_max"]:
                node["seq_max"] = seq

        packet_time = parse_time(packet.get("timestamp")) or created
        if packet_time is not None and (node["last_ts"] is None or packet_time > node["last_ts"]):
            node["last_ts"] = packet_time

        rssi_value = _as_float(packet.get("rssi"))
        if rssi_value is not None:
            rssi.add(rssi_value)
            node["rssi"].add(rssi_value)

        snr_value = _as_float(packet.get("snr"))
        if snr_value is not None:
            snr.add(snr_value)

        battery_value = _as_float(packet.get("battery"))
        if battery_value is not None:
            battery.add(battery_value)

        metric_map = packet.get("metrics")
        metric_preview: dict[str, float] = {}
        if isinstance(metric_map, dict):
            for key, value in metric_map.items():
                number = _as_float(value)
                if isinstance(key, str) and key and number is not None:
                    metrics[key].add(number)
                    metric_preview[key] = number

        recent.append(
            {
                "id": int(row_id),
                "created_at": created,
                "node_id": node_key,
                "gateway_id": gateway_key,
                "seq": seq if isinstance(seq, int) and not isinstance(seq, bool) else None,
                "metrics": metric_preview,
                "invalid": False,
            }
        )

    return {
        "total": total,
        "id_min": bounds[0],
        "id_max": bounds[1],
        "oldest": parse_time(bounds[2]),
        "newest": parse_time(bounds[3]),
        "invalid_json": invalid_json,
        "missing_node": missing_node,
        "by_node": dict(by_node),
        "by_gateway": dict(by_gateway),
        "metrics": dict(metrics),
        "rssi": rssi,
        "snr": snr,
        "battery": battery,
        "recent": recent,
    }


def _as_float(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def print_summary(path: Path, summary: dict[str, Any], recent_limit: int) -> None:
    size = path.stat().st_size
    print("Ringkasan buffer gateway")
    print("=" * 72)
    print(f"Database     : {path}")
    print(f"Ukuran file  : {format_bytes(size)}")
    print(f"Tabel        : buffer")
    print()
    print("Antrian")
    print(f"  Jumlah       : {summary['total']}")
    if summary["total"] == 0:
        print("  Status       : kosong (semua paket sudah terkirim, atau belum ada data)")
        return

    print(f"  Rentang ID   : {summary['id_min']} .. {summary['id_max']}")
    print(f"  Tertua       : {format_time(summary['oldest'])}")
    print(f"  Terbaru      : {format_time(summary['newest'])}")
    if summary["oldest"] is not None and summary["newest"] is not None:
        span = summary["newest"] - summary["oldest"]
        print(f"  Rentang waktu: {_format_span(span.total_seconds())}")
    age = None
    if summary["oldest"] is not None:
        age = (datetime.now(timezone.utc) - summary["oldest"]).total_seconds()
    if age is not None and age >= 0:
        print(f"  Umur antrean : paket tertua menunggu {_format_span(age)}")
    print(f"  JSON rusak   : {summary['invalid_json']}")
    print(f"  Tanpa node   : {summary['missing_node']}")

    print()
    print("Per gateway")
    for gateway_id, count in sorted(summary["by_gateway"].items(), key=lambda item: (-item[1], item[0])):
        print(f"  {gateway_id:<16} {count:>6} paket")

    print()
    print("Per node")
    print(f"  {'node':<16} {'paket':>6}  {'seq':<16} {'rssi avg':>8}  terakhir")
    nodes = sorted(summary["by_node"].items(), key=lambda item: (-item[1]["count"], item[0]))
    for node_id, info in nodes:
        if info["seq_min"] is None:
            seq_text = "-"
        elif info["seq_min"] == info["seq_max"]:
            seq_text = str(info["seq_min"])
        else:
            seq_text = f"{info['seq_min']}..{info['seq_max']}"
        print(
            f"  {node_id:<16} {info['count']:>6}  {seq_text:<16} "
            f"{format_number(info['rssi'].avg(), 1):>8}  {format_time(info['last_ts'])}"
        )

    print()
    print("Radio")
    _print_stat("rssi (dBm)", summary["rssi"], digits=1)
    _print_stat("snr (dB)", summary["snr"], digits=2)
    _print_stat("battery (V)", summary["battery"], digits=3)

    print()
    print("Metrik")
    if not summary["metrics"]:
        print("  (tidak ada metrics numerik)")
    else:
        print(f"  {'metrik':<16} {'n':>6}  {'min':>10} {'avg':>10} {'max':>10}")
        for name, stats in sorted(summary["metrics"].items()):
            print(
                f"  {name:<16} {stats.count:>6}  "
                f"{format_number(stats.min()):>10} "
                f"{format_number(stats.avg()):>10} "
                f"{format_number(stats.max()):>10}"
            )

    if recent_limit <= 0:
        return

    print()
    print(f"Paket terbaru ({min(recent_limit, summary['total'])} dari {summary['total']})")
    shown = summary["recent"][-recent_limit:]
    for item in reversed(shown):
        if item["invalid"]:
            print(f"  #{item['id']:<6} {format_time(item['created_at'])}  JSON rusak")
            continue
        metrics_text = ", ".join(
            f"{key}={value:g}" for key, value in sorted(item["metrics"].items())
        ) or "-"
        seq_text = "-" if item["seq"] is None else str(item["seq"])
        print(
            f"  #{item['id']:<6} {format_time(item['created_at'])}  "
            f"{item['node_id']}  seq={seq_text}  {metrics_text}"
        )


def _print_stat(label: str, stats: _Stats, digits: int) -> None:
    if stats.count == 0:
        print(f"  {label:<16} -")
        return
    print(
        f"  {label:<16} n={stats.count:<4} "
        f"min={format_number(stats.min(), digits)}  "
        f"avg={format_number(stats.avg(), digits)}  "
        f"max={format_number(stats.max(), digits)}"
    )


def _format_span(seconds: float) -> str:
    total = max(0, int(seconds))
    days, rest = divmod(total, 86400)
    hours, rest = divmod(rest, 3600)
    minutes, secs = divmod(rest, 60)
    parts: list[str] = []
    if days:
        parts.append(f"{days} hari")
    if hours:
        parts.append(f"{hours} jam")
    if minutes:
        parts.append(f"{minutes} mnt")
    if secs or not parts:
        parts.append(f"{secs} dtk")
    return " ".join(parts)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Tampilkan ringkasan isi database antrian SQLite gateway."
    )
    parser.add_argument(
        "--database",
        help="Path file SQLite. Default: LORA_BUFFER_DB di gateway/.env, atau gateway_buffer.db",
    )
    parser.add_argument(
        "--recent",
        type=int,
        default=5,
        help="Jumlah paket terbaru yang ditampilkan di bawah ringkasan (0 = sembunyikan). Default: 5",
    )
    args = parser.parse_args()
    if args.recent < 0:
        raise SystemExit("--recent tidak boleh negatif")

    path = resolve_database(args.database)
    if not path.is_file():
        raise SystemExit(f"Database tidak ditemukan: {path}")

    try:
        connection = open_readonly(path)
    except sqlite3.Error as exc:
        raise SystemExit(f"Gagal membuka database: {exc}") from exc

    try:
        names = table_names(connection)
        if "buffer" not in names:
            listed = ", ".join(names) or "(tidak ada tabel)"
            raise SystemExit(f"Tabel buffer tidak ada. Tabel yang ditemukan: {listed}")
        summary = summarize(connection)
    finally:
        connection.close()

    print_summary(path, summary, args.recent)


if __name__ == "__main__":
    try:
        main()
    except BrokenPipeError:
        sys.exit(0)
