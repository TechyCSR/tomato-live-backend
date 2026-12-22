import asyncio
from pathlib import Path

from alembic import command
from alembic.config import Config


def _upgrade_head() -> None:
    root_dir = Path(__file__).resolve().parents[2]
    alembic_ini = root_dir / "alembic.ini"
    cfg = Config(str(alembic_ini))
    cfg.set_main_option("script_location", str(root_dir / "alembic"))
    command.upgrade(cfg, "head")


async def run_migrations() -> None:
    """Run Alembic migrations in a dedicated worker thread to avoid event-loop nesting."""
    await asyncio.to_thread(_upgrade_head)
