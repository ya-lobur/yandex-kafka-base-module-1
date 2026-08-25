FROM python:3.14-slim-bookworm

# Устанавливаем uv из официального образа uv, а само приложение запускаем
# на популярном официальном slim-образе Python.
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

# Отдельный слой для зависимостей: изменения исходников не заставляют Docker
# скачивать их заново.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY src ./src
RUN uv sync --frozen --no-dev

CMD ["uv", "run", "--frozen", "--no-dev", "kafka-app", "--help"]
