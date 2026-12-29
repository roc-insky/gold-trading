"""Run the GridBot web control panel with uvicorn."""

from __future__ import annotations

import uvicorn

from gridbot.config import get_settings
from gridbot.db.session import create_engine, create_session_factory
from gridbot.logging_config import configure_logging
from gridbot.web.app import create_app


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine = create_engine(settings.database_url)
    session_factory = create_session_factory(engine)
    app = create_app(settings, session_factory)
    uvicorn.run(app, host=settings.web_host, port=settings.web_port, log_config=None)


if __name__ == "__main__":
    main()
