import logging


def setup_logger(name, level=logging.INFO):
    """
    Configure a logger for container-friendly stdout logging.

    Args:
        name (str): The name of the logger (usually __name__ of the module).
        level (int): The minimum logging level to capture (e.g., logging.DEBUG, logging.INFO).

    Returns:
        logging.Logger: A configured logger instance.
    """
    logger = logging.getLogger(name)
    logger.setLevel(level)
    logger.propagate = False

    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setLevel(level)

        handler.setFormatter(
            logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
        )

        logger.addHandler(handler)

    return logger
