import re
from pathlib import Path

import asyncpg

_MIGRATION_NAME = re.compile(r"^(\d+)_.*\.sql$")


class MigrationRunner:
    def __init__(self, directory: Path) -> None:
        self.directory = directory

    @classmethod
    def from_project_root(cls) -> "MigrationRunner":
        root = Path(__file__).resolve().parents[3]
        return cls(root / "migrations")

    async def apply(self, pool: asyncpg.Pool) -> list[int]:
        files = sorted(self.directory.glob("*.sql"))
        migrations: list[tuple[int, Path]] = []
        for path in files:
            match = _MIGRATION_NAME.fullmatch(path.name)
            if match is None:
                raise RuntimeError(f"invalid migration filename: {path.name}")
            migrations.append((int(match.group(1)), path))
        versions = [version for version, _ in migrations]
        if len(versions) != len(set(versions)):
            raise RuntimeError("migration version numbers must be unique")

        applied: list[int] = []
        async with pool.acquire() as connection, connection.transaction():
            await connection.execute(
                "SELECT pg_advisory_xact_lock(hashtext('pulsesync:migrations'))"
            )
            await connection.execute(
                """CREATE TABLE IF NOT EXISTS schema_migrations (
                        version BIGINT PRIMARY KEY,
                        filename TEXT NOT NULL,
                        applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
                    )"""
            )
            known = {
                int(row["version"])
                for row in await connection.fetch("SELECT version FROM schema_migrations")
            }
            for version, path in migrations:
                if version in known:
                    continue
                await connection.execute(path.read_text(encoding="utf-8"))
                await connection.execute(
                    "INSERT INTO schema_migrations(version, filename) VALUES($1, $2)",
                    version,
                    path.name,
                )
                applied.append(version)
        return applied
