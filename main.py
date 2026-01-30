import os
import asyncio
from dotenv import load_dotenv
from src.controller import TradingController


async def main():
    """Main entry point for the trading application"""
    # Database configuration from environment
    db_config = {
        "user": os.getenv("POSTGRES_USER"),
        "password": os.getenv("POSTGRES_PASSWORD"),
        "host": os.getenv("POSTGRES_HOST"),
        "port": int(os.getenv("POSTGRES_PORT")),
        "dbname": os.getenv("POSTGRES_DB"),
    }

    # Batch processing configuration
    batch_size = int(os.getenv("BATCH_SIZE", "100"))

    # Create and run controller
    controller = TradingController(db_config=db_config, batch_size=batch_size)
    await controller.run()


if __name__ == "__main__":
    load_dotenv()

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Shutting down")
        ## Clean up resources if needed
