import logging
import os


def setup_logger(name, log_file="application.log", level=logging.INFO):
    """
    Function to set up a logger that logs to both console and a file.

    Args:
        name (str): The name of the logger (usually __name__ of the module).
        log_file (str): The name of the file to write logs to.
        level (int): The minimum logging level to capture (e.g., logging.DEBUG, logging.INFO).

    Returns:
        logging.Logger: A configured logger instance.
    """
    # Create the logger
    logger = logging.getLogger(name)
    logger.setLevel(level)

    # Ensure the logger doesn't add duplicate handlers if called multiple times
    if not logger.handlers:
        # Create file handler
        fh = logging.FileHandler(log_file)
        fh.setLevel(logging.DEBUG)  # Log all debug messages and above to the file

        # Create console handler
        ch = logging.StreamHandler()
        ch.setLevel(logging.INFO)  # Log info messages and above to the console

        # Create formatter and add it to the handlers
        # The format includes timestamp, logger name, log level, and message
        formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        )
        fh.setFormatter(formatter)
        ch.setFormatter(formatter)

        # Add the handlers to the logger
        logger.addHandler(fh)
        logger.addHandler(ch)

    return logger


if __name__ == "__main__":
    # Example usage:
    # Create a logger instance for the main script
    main_logger = setup_logger("main_script")

    main_logger.debug("This is a debug message (only in file)")
    main_logger.info("This is an info message (console and file)")
    main_logger.warning("This is a warning message (console and file)")
    main_logger.error("This is an error message (console and file)")
    main_logger.critical("This is a critical message (console and file)")
