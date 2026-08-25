import signal

from src.app import Application
from src.config import Settings


if __name__ == "__main__":
    application = Application(Settings.from_env())
    signal.signal(signal.SIGINT, lambda *_args: application.stop())
    signal.signal(signal.SIGTERM, lambda *_args: application.stop())
    application.run()
