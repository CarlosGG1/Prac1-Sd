# WM_FO (operario).  docker build -f WM_FO/Dockerfile -t wm_fo .
FROM gcc:14 AS compilacion
RUN apt-get update && apt-get install -y --no-install-recommends librdkafka-dev && rm -rf /var/lib/apt/lists/*
COPY common/wm_kafka.h WM_FO/WM_FO.c /src/
RUN gcc -Wall -O2 /src/WM_FO.c -o /src/WM_FO -lrdkafka -pthread

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends librdkafka1 && rm -rf /var/lib/apt/lists/*
COPY --from=compilacion /src/WM_FO /usr/local/bin/WM_FO
COPY WM_FO/servicios.txt /app/servicios.txt
WORKDIR /app
ENTRYPOINT ["WM_FO"]
