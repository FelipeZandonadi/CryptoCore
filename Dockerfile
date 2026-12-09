FROM python:3.13-slim

WORKDIR /app

COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/uv

COPY pyproject.toml uv.lock ./

RUN uv sync --no-dev --frozen

COPY . .

# Default apenas para conveniência local. O orquestrador sobrescreve o
# comando para escolher a camada (ex.: containerOverrides no ECS RunTask).
CMD ["uv", "run", "main.py", "raw"]