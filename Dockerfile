FROM python:3.15.3-alpine AS base
RUN apk add --no-cache tzdata && mkdir -m 0700 /data && chown 65534:65534 /data
WORKDIR /app
ENV PATH="/app/.venv/bin:$PATH" PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

FROM base AS build
RUN pip install --no-cache-dir uv==0.14.0
ENV UV_PYTHON_DOWNLOADS=never UV_NO_CACHE=1
COPY pyproject.toml uv.lock README.md LICENSE ./
RUN uv sync --locked --no-dev --no-install-project
COPY ocpp_solar_controller/ ocpp_solar_controller/
RUN uv sync --locked --no-dev --no-editable

FROM build AS test
RUN uv sync --locked --no-editable && mkdir /checks && chown 65534:65534 /checks
WORKDIR /checks
COPY tests/ tests/
COPY pyproject.toml ./
USER 65534:65534
CMD ["pytest"]

FROM base AS runtime
COPY --from=build /app/.venv /app/.venv
USER 65534:65534
EXPOSE 9000
CMD ["ocpp-solar-controller"]
