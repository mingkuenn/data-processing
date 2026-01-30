# Use a lightweight Python base
FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim


# Install the project into `/app`
WORKDIR /app

# Enable bytecode compilation
ENV UV_COMPILE_BYTECODE=1

# Copy from the cache instead of linking since it's a mounted volume
ENV UV_LINK_MODE=copy

# Omit development dependencies
ENV UV_NO_DEV=1

# Ensure installed tools can be executed out of the box
ENV UV_TOOL_BIN_DIR=/usr/local/bin


# Install the project's dependencies using the lockfile and settings
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --locked --no-install-project

# Copy your source code
COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked

# Place /app/.venv/bin at the beginning of the PATH
ENV PATH="/app/.venv/bin:$PATH"

# Reset the entrypoint, don't invoke `uv`
ENTRYPOINT []

# # Use the non-root user to run our application
# USER nonroot

# Run your script
CMD ["uv", "run", "main.py"]