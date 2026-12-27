import os
import sys
from pathlib import Path

_lib_dir = Path(__file__).resolve().parent / "lib"
if _lib_dir.is_dir():
    try:
        import asyncpg  # noqa: F401
        import fastapi  # noqa: F401
        import pydantic_core  # noqa: F401
        import uvicorn  # noqa: F401
    except ImportError:
        sys.path.insert(0, str(_lib_dir))

import uvicorn


def main() -> None:
    """Start the FastAPI server honoring Zoho Catalyst AppSail and standard PORT env vars."""
    raw_port = (
        os.getenv("X_ZOHO_CATALYST_LISTEN_PORT")
        or os.getenv("PORT")
        or "8000"
    )
    port = int(raw_port)
    uvicorn.run(
        "app.main:app",
        host="0.0.0.0",
        port=port,
        log_level=os.getenv("LOG_LEVEL", "info").lower(),
    )


if __name__ == "__main__":
    main()
