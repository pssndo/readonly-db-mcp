#!/usr/bin/env python3
"""Smoke test of the *installed wheel*.

Builds nothing itself: pass the path of a built wheel (or let it pick the newest
one in ``dist/``). It creates a clean virtualenv, installs the wheel with a fresh
dependency resolve, starts ``readonly-db-mcp`` against a throwaway SQLite file,
speaks JSON-RPC over stdio and fails unless the expected tools are listed.

Usage: python scripts/smoke_test_wheel.py [path/to/wheel.whl]
Requires ``uv`` on PATH.
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

EXPECTED_TOOLS = {
    "query_postgres",
    "query_clickhouse",
    "query_mysql",
    "query_mariadb",
    "query_sqlite",
    "list_databases",
    "list_tables",
    "describe_table",
    "sample_table",
    "explain_query",
    "usage_guide",
}
TIMEOUT = 60


def find_wheel(arg: str | None) -> Path:
    """Return the wheel to test: the given path, or the newest wheel in dist/."""
    if arg:
        return Path(arg).resolve()
    wheels = sorted(Path("dist").glob("*.whl"), key=lambda p: p.stat().st_mtime)
    if not wheels:
        sys.exit("FAIL: no wheel given and none found in dist/")
    return wheels[-1].resolve()


def main() -> int:
    wheel = find_wheel(sys.argv[1] if len(sys.argv) > 1 else None)
    with tempfile.TemporaryDirectory() as tmp_s:
        tmp = Path(tmp_s)
        venv = tmp / "venv"
        subprocess.run(["uv", "venv", "--quiet", str(venv)], check=True, timeout=TIMEOUT)
        bindir = venv / ("Scripts" if os.name == "nt" else "bin")
        python = bindir / ("python.exe" if os.name == "nt" else "python")
        subprocess.run(
            ["uv", "pip", "install", "--quiet", "--python", str(python), "--no-cache", str(wheel)],
            check=True,
            timeout=600,
        )
        freeze = subprocess.run(
            ["uv", "pip", "freeze", "--python", str(python)], capture_output=True, text=True, check=True
        ).stdout
        mcp_line = next((line for line in freeze.splitlines() if line.lower().startswith("mcp==")), "mcp: not found")
        print(f"resolved: {mcp_line}")

        db = tmp / "smoke.db"
        con = sqlite3.connect(db)
        con.execute("CREATE TABLE t (id INTEGER)")
        con.commit()
        con.close()

        env = {k: v for k, v in os.environ.items() if not k.startswith(("PG_", "CH_", "MYSQL_", "MARIADB_", "SQLITE_"))}
        env.update({"SQLITE_1_NAME": "smoke", "SQLITE_1_PATH": str(db)})
        msgs = [
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": {"name": "smoke", "version": "0"},
                },
            },
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        ]
        # Run from the temp dir so the source tree is never importable and no .env is picked up.
        proc = subprocess.run(
            [str(bindir / "readonly-db-mcp")],
            input="".join(json.dumps(m) + "\n" for m in msgs),
            capture_output=True,
            text=True,
            env=env,
            cwd=tmp,
            timeout=TIMEOUT,
            check=False,
        )
        # stdin closes after the messages, so the server exits once it has answered.
        responses = {}
        for line in proc.stdout.splitlines():
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict) and "id" in obj:
                responses[obj["id"]] = obj
        if 1 not in responses or 2 not in responses:
            print(f"FAIL: missing responses. exit={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}")
            return 1
        tools = {t["name"] for t in responses[2].get("result", {}).get("tools", [])}
        if tools != EXPECTED_TOOLS:
            print(f"FAIL: missing={sorted(EXPECTED_TOOLS - tools)} unexpected={sorted(tools - EXPECTED_TOOLS)}")
            return 1
        print(f"OK: {len(tools)} tools from {wheel.name}")
        return 0


if __name__ == "__main__":
    sys.exit(main())
