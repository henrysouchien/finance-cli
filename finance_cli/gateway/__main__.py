"""Run the finance gateway server."""
import logging
import os
import sys

sys.modules.setdefault("rfc3987_syntax", None)  # type: ignore[arg-type]

import uvicorn  # noqa: E402

from finance_cli.config import load_dotenv  # noqa: E402
from finance_cli.logging_config import setup_logging  # noqa: E402

from .config import load_settings  # noqa: E402
from .server import create_app  # noqa: E402

_VALID_LOG_LEVELS = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}


def main() -> None:
    load_dotenv()
    setup_logging()
    raw_level = os.getenv("FINANCE_CLI_LOG_LEVEL", "INFO").strip().upper()
    level = raw_level if raw_level in _VALID_LOG_LEVELS else "INFO"
    logging.getLogger("finance_cli").setLevel(getattr(logging, level))
    settings = load_settings()
    app = create_app(settings)
    uvicorn.run(app, host=settings.host, port=settings.port)


if __name__ == "__main__":
    main()
