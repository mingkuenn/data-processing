from psycopg_pool import AsyncConnectionPool
import os
from typing import Optional


class Database:
    def __init__(self, db_config: Optional[dict] = None):
        """Initialize database connection manager.

        Args:
            db_config: Configuration dict with keys: user, password, host, port, dbname
        """
        self.db_config = db_config
        self.pool = None

    async def connect(self):
        """Establish async connection pool to the database."""
        if not self.db_config:
            raise ValueError("Database configuration is required to connect.")

        # Extract configuration parameters
        user = self.db_config.get("user")
        password = self.db_config.get("password")
        host = self.db_config.get("host", "localhost")
        port = self.db_config.get("port", 5434)
        dbname = self.db_config.get("dbname")

        # Build connection string
        dsn = f"postgresql://{user}:{password}@{host}:{port}/{dbname}"

        # Initialize async connection pool
        if not self.pool:
            self.pool = AsyncConnectionPool(
                conninfo=dsn,
                min_size=1,
                max_size=10,
                # Force open = False
                open=False,
            )
            await self.pool.open(timeout=10)  # This throws error if connection fails

    async def get_connection(self):
        if not self.pool:
            raise Exception("Connection pool is not initialized. Call connect() first.")
        return await self.pool.getconn()

    async def release_connection(self, conn):
        if self.pool:
            await self.pool.putconn(conn)

    async def close_all_connections(self):
        if self.pool:
            await self.pool.close()
