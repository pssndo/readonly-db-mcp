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
import threading
import time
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
        proc = subprocess.Popen(  # noqa: S603
            [str(bindir / "readonly-db-mcp")],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
            cwd=tmp,
        )
        responses: dict[int, dict] = {}

        def read_stdout() -> None:
            assert proc.stdout is not None
            for line in proc.stdout:
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(obj, dict) and "id" in obj:
                    responses[obj["id"]] = obj

        reader = threading.Thread(target=read_stdout, daemon=True)
        reader.start()
        assert proc.stdin is not None
        for m in msgs:
            proc.stdin.write(json.dumps(m) + "\n")
            proc.stdin.flush()
        # Keep stdin open until the replies arrive: closing it makes the server shut down immediately.
        deadline = time.monotonic() + TIMEOUT
        while 2 not in responses and proc.poll() is None and time.monotonic() < deadline:
            time.sleep(0.1)
        proc.stdin.close()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        reader.join(timeout=5)
        assert proc.stderr is not None
        stderr = proc.stderr.read()
        if 1 not in responses or 2 not in responses:
            print(f"FAIL: missing responses. exit={proc.returncode}\nresponses: {responses}\nstderr:\n{stderr}")
            return 1
        tools = {t["name"] for t in responses[2].get("result", {}).get("tools", [])}
        if tools != EXPECTED_TOOLS:
            print(f"FAIL: missing={sorted(EXPECTED_TOOLS - tools)} unexpected={sorted(tools - EXPECTED_TOOLS)}")
            return 1
        print(f"OK: {len(tools)} tools from {wheel.name}")
        return 0


if __name__ == "__main__":
    sys.exit(main())
