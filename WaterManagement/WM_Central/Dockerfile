# WM_Central. Se construye desde la raíz del repositorio:  docker build -f WM_Central/Dockerfile -t wm_central .
# Etapa 1: compilar
FROM gcc:14 AS compilacion
RUN apt-get update && apt-get install -y --no-install-recommends libsqlite3-dev librdkafka-dev libssl-dev && rm -rf /var/lib/apt/lists/*
COPY common/wm_kafka.h common/wm_crypto.h WM_Central/WM_Central.c WM_Central/wm_auditoria.h /src/
RUN gcc -Wall -O2 /src/WM_Central.c -o /src/WM_Central -lsqlite3 -lrdkafka -lcrypto

# Etapa 2: imagen pequeña solo con el ejecutable y las librerías
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends libsqlite3-0 librdkafka1 libssl3 sqlite3 tzdata && rm -rf /var/lib/apt/lists/*
COPY --from=compilacion /src/WM_Central /usr/local/bin/WM_Central
WORKDIR /data
ENV PORT=8080 BROKER_HOST=127.0.0.1 BROKER_PORT=9092
CMD ["sh", "-c", "exec WM_Central ${PORT} ${BROKER_HOST} ${BROKER_PORT}"]
