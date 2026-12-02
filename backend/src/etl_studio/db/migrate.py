"""Run the app database migrations from code (used at app startup and by tests)."""

from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy.engine.url import make_url

# backend/src/etl_studio/db/migrate.py -> backend/
# ponytail: needs a source checkout (editable install); a wheel would have to package migrations.
_BACKEND_DIR = Path(__file__).resolve().parents[3]


def upgrade_to_head(url: str) -> None:
    """Migrate the database at ``url`` to the latest revision, independent of the CWD."""
    parsed = make_url(url)
    if parsed.get_backend_name() == "sqlite" and parsed.database not in (None, "", ":memory:"):
        # SQLite creates the file but not its directory (default URL is ./data/app.db).
        Path(str(parsed.database)).parent.mkdir(parents=True, exist_ok=True)

    cfg = Config(str(_BACKEND_DIR / "alembic.ini"))
    cfg.set_main_option("script_location", str(_BACKEND_DIR / "migrations").replace("%", "%%"))
    # ConfigParser interpolates "%", which URL-encoded passwords contain; escape it.
    cfg.set_main_option("sqlalchemy.url", url.replace("%", "%%"))
    command.upgrade(cfg, "head")
