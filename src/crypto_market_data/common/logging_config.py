import logging
from logging.handlers import RotatingFileHandler

from crypto_market_data.common.config import PROJECT_ROOT, settings


def setup_logging():
    """
    Configure application-wide console and file logging.
    """

    # Create the log directory.
    log_directory = PROJECT_ROOT / "logs"
    log_directory.mkdir(parents=True, exist_ok=True)

    # Define the log file.
    log_file = log_directory / "crypto_market_data.log"

    # Read the logging level from configuration.
    log_level = getattr(logging, settings.log_level.upper(), logging.INFO)

    # Define log format.
    log_format = "%(asctime)s | %(levelname)s | " "%(name)s | %(message)s"

    date_format = "%Y-%m-%d %H:%M:%S"

    # Send logs to the terminal.
    console_handler = logging.StreamHandler()

    # Save logs to a rotating file.
    file_handler = RotatingFileHandler(
        log_file, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8"
    )

    # Configure the root logger.
    logging.basicConfig(
        level=log_level,
        format=log_format,
        datefmt=date_format,
        handlers=[console_handler, file_handler],
    )
