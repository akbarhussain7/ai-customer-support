import logging


def configure_logging(level: int = logging.INFO) -> None:
    """Ensure app.* loggers emit INFO+ logs even under Uvicorn's custom logger config."""
    app_logger = logging.getLogger("app")
    app_logger.setLevel(level)
    if not app_logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(
            logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s")
        )
        app_logger.addHandler(handler)


configure_logging()
