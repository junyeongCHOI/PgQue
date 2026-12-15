ARG POSTGRES_IMAGE=postgres:17
FROM ${POSTGRES_IMAGE}
ARG PG_CRON_VERSION=1.6.8-2.pgdg13+1
RUN set -eu; \
    test "$PG_MAJOR" = '17'; \
    server="$(postgres --version)"; \
    apt-get update; \
    apt-get install -y --no-install-recommends "postgresql-17-cron=${PG_CRON_VERSION}"; \
    test "$server" = "$(postgres --version)"; \
    test -r /usr/share/postgresql/17/extension/pg_cron.control; \
    rm -rf /var/lib/apt/lists/*

COPY *.sql /queue-src/
