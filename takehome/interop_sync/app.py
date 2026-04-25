"""FastAPI surface — thin HTTP layer over :class:`IngestionEngine`.

Configuration is read from the environment so the same package can be
exercised by tests (with explicit overrides) and by ``poetry run
interop-serve`` in development.
"""

from __future__ import annotations

import os
from pathlib import Path

import uvicorn
from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse

from interop_sync.engine import IngestionEngine, IngestionPaths
from interop_sync.tables import TABLES


DEFAULT_DSN = "postgresql://interop:interop@localhost:5432/interop"


def _resolve_paths() -> IngestionPaths:
    return IngestionPaths.under(Path(os.environ.get("APP_ROOT", ".")).resolve())


def _resolve_dsn() -> str:
    return os.environ.get("DATABASE_URL", DEFAULT_DSN)


def create_app(
    engine_factory=None,
) -> FastAPI:
    """Application factory.

    ``engine_factory`` is a zero-argument callable returning a fresh
    :class:`IngestionEngine`; passing one in is what tests use to bypass
    the real Postgres connection.
    """
    factory = engine_factory or _default_engine_factory
    app = FastAPI(title="interop incremental sync service")

    @app.get("/health")
    def health() -> dict:
        return {"ok": True}

    @app.post("/ingest")
    def ingest(
        dry_run: bool = Query(
            False,
            description=(
                "If true, compute and return the manifest but write nothing "
                "to disk and do not advance the checkpoint."
            ),
        ),
    ) -> JSONResponse:
        engine = factory()
        return JSONResponse(engine.run(dry_run=dry_run))

    return app


def _default_engine_factory() -> IngestionEngine:
    return IngestionEngine.from_paths(
        dsn=_resolve_dsn(),
        paths=_resolve_paths(),
        tables=TABLES,
    )


app = create_app()


def run() -> None:
    """Entry point referenced by ``[project.scripts]`` in pyproject.toml."""
    uvicorn.run(
        "interop_sync.app:app",
        host=os.environ.get("HOST", "127.0.0.1"),
        port=int(os.environ.get("PORT", "8000")),
        reload=False,
    )


if __name__ == "__main__":
    run()
