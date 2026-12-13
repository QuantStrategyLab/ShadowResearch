FROM python:3.12-slim-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends git
WORKDIR /app
COPY pyproject.toml .
COPY src/ src/
RUN python -m pip install --no-cache-dir --no-compile --target /deps .

FROM python:3.12-slim-bookworm
WORKDIR /app
COPY --from=builder /deps/ /app/src/
COPY specs/ /app/specs/
COPY config/v2-s4-scheduler.json /app/config/
ENV PYTHONPATH=/app/src PYTHONDONTWRITEBYTECODE=1
USER 10001:10001
ENTRYPOINT ["python", "-m", "shadow.v2_observation"]
