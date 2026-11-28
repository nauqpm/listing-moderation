FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

RUN addgroup --system app && adduser --system --ingroup app app

COPY pyproject.toml ./
RUN python -c "import subprocess, sys, tomllib; deps = tomllib.load(open('pyproject.toml', 'rb'))['project']['dependencies']; subprocess.check_call([sys.executable, '-m', 'pip', 'install', '--no-cache-dir', *deps])"

COPY src ./src
COPY alembic.ini ./
COPY alembic ./alembic
COPY seed ./seed

RUN pip install --no-cache-dir --no-deps .

USER app
EXPOSE 8080

CMD ["uvicorn", "listing_moderation.adapters.inbound.http.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8080"]

FROM runtime AS test

USER root

RUN python -c "import subprocess, sys, tomllib; deps = tomllib.load(open('pyproject.toml', 'rb'))['project']['optional-dependencies']['dev']; subprocess.check_call([sys.executable, '-m', 'pip', 'install', '--no-cache-dir', *deps])" \
    && mkdir -p /app/.pytest_cache /app/.ruff_cache \
    && chown -R app:app /app/.pytest_cache /app/.ruff_cache

COPY tests ./tests

USER app

CMD ["pytest", "-v"]
