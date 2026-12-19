FROM ubuntu:24.04

WORKDIR /app

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    procps ca-certificates && \
    rm -rf /var/lib/apt/lists/*

COPY bin/worker-agent /app/worker-agent
COPY bin/session-worker /app/session-worker

EXPOSE 8080

ENTRYPOINT ["/app/worker-agent"]