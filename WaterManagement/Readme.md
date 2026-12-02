# WaterManagement · Sistemas Distribuidos 2026/27 · Release 2

Simulación distribuida de la gestión del riego de los parques de una ciudad: CENTRAL, estaciones de riego (WS = Monitor + Engine), operarios (FO), registro de estaciones, oficina meteorológica, API REST y web pública.

## 1. Estructura del repositorio

| Carpeta / fichero | Módulo | Lenguaje | Dónde se despliega |
|---|---|---|---|
| `WM_Central/` | **WM_Central**: lógica central, servidor de sockets, consumidor Kafka, auditoría | C | Nube (AWS EC2) |
| `WM_WS/` | **WM_WS_M** (Monitor) y **WM_WS_E** (Engine) de la estación | C | PC de laboratorio 2 |
| `WM_FO/` | **WM_FO**: aplicación del operario (+ `servicios.txt` de ejemplo) | C | PC de laboratorio 1 |
| `WM_Registry/` | **WM_Registry**: API REST HTTPS de alta/baja y tokens de las WS | Python (Flask) | Nube |
| `API_Central/` | **API_Central**: API REST HTTPS de consulta y de avisos de WM_W | Python (Flask) | Nube |
| `Front/` | **Front**: web pública con el panel de CENTRAL | Python (Flask) + HTML/JS | Nube |
| `WM_W/` | **WM_W**: oficina meteorológica (OpenWeather) | Python | PC de laboratorio 1 |
| `common/` | Código compartido: Kafka (`wm_kafka.h`), cifrado AES-GCM (`wm_crypto.h`), BD (`wm_bd.py`) | C / Python | — |
| `certs/` | Script del certificado autofirmado del servidor (las claves NO se suben) | — | Nube |
| `compose.nube.yml` | Despliegue de toda la parte cloud (Kafka, CENTRAL, BD, Registry, API, Front) | Docker Compose | Nube |
| `Dockerfile.python` | Imagen común de los módulos Python | Docker | — |
| `../.github/workflows/deploy.yml` | CI/CD: imágenes a Docker Hub y despliegue en la EC2 (en la raíz del repo, donde GitHub lo busca) | GitHub Actions | — |
| `prompts/` | Prompts usados con asistentes de IA (exigido por el enunciado) | — | — |
| `Nombres.txt` | Integrantes del grupo | — | — |

## 2. Arquitectura

```
 PC LAB 1                          NUBE (AWS EC2)                              PC LAB 2
 ┌──────────┐  Kafka 9092   ┌──────────────────────────────────┐  sockets 8080   ┌───────────┐ socket local ┌──────────┐
 │ WM_FO ×N ├──────────────►│ Kafka ◄──────► WM_Central ◄──────┼────────────────┤ WM_WS_M ×N├─────────────►│ WM_WS_E  │
 └──────────┘               │                  │  SQLite         │  HTTPS 8443     │ (Monitor) │ 127.0.0.1    │ (Engine) │
 ┌──────────┐ HTTPS 8000    │ API_Central ─────┤ central.db      ├────────────────►│           │              └────┬─────┘
 │  WM_W    ├──────────────►│ WM_Registry ─────┘                 │                 └───────────┘                   │
 └────┬─────┘               │ Front (HTTP 5000) ──► API_Central   │◄───────────────── Kafka 9092 (cifrado) ─────────┘
      │ HTTPS               └──────────────────────────────────┘
      ▼ OpenWeather                           ▲ navegador (cualquiera): http://IP:5000
```

Puertos de la EC2 (grupo de seguridad, entrada TCP): **22, 5000, 8000, 8080, 8443, 9092**.

### Protocolos

**Sockets con CENTRAL** (texto, campos separados por `#`, una conexión por mensaje):

| Trama | Quién | Respuesta |
|---|---|---|
| `AUTH#ID#cifrado(token, "AUTENTICAR")` | Monitor | `OK#cifrado(token, clave_sesión)` o `ERROR#NO_REGISTRADA / SIN_TOKEN / TOKEN_CADUCADO / CREDENCIAL_INCORRECTA` |
| `SEC#ID#cifrado(clave_sesión, "ESTADO#OK" \| "ALERTA#texto" \| "RECUPERADA#texto")` | Monitor | `SEC#cifrado(...)` o `ERROR#REVOCADA / NO_COMPRENSIBLE` |
| `CLIMA#TOKEN_INTERNO#ws\|alerta\|temp\|ciudad\|desc`, `METEO#...`, `PING#...` | API_Central (solo 127.0.0.1) | `STATUS#OK` o `ERROR#...` |

**Monitor ↔ Engine** (socket local): `ASIGNACION#ID`, `CLAVE#clave`, `HEARTBEAT#<estado de CENTRAL>` cada segundo → `STATUS#OK` / `STATUS#KO#FUGA_DETECTADA`.

**Kafka** (topics): `peticiones_riego` (FO→CENTRAL), `notificaciones_fo` (CENTRAL→FO), `ordenes_ws` (CENTRAL→Engine, **cifrado**), `eventos_ws` (Engine→CENTRAL, **cifrado**), `alertas_agua`. La clave de cada mensaje es el ID de la WS u operario, así los mensajes de una misma estación llegan en orden.

**REST**: ver la cabecera de `WM_Registry/wm_registry.py` y `API_Central/api_central.py`.

*Sobre `<STX><DATA><ETX><LRC>`*: el enunciado lo recomienda, pero no es obligatorio. Usamos tramas de texto con `#`, una petición y una respuesta por conexión TCP. La integridad la garantiza el cifrado AES-GCM: su etiqueta de 16 bytes detecta cualquier alteración, cosa que un LRC (un XOR) no hace frente a un atacante.

## 3. Seguridad

* **Canal seguro WS ↔ WM_Registry**: HTTPS (TLS 1.2 como mínimo) con certificado autofirmado. El Monitor **verifica** el certificado (fichero `servidor.crt`) y que esté emitido para la IP del servidor. Así se evita un MITM.
* **Credenciales**: en el alta, el Registry entrega un `secreto` permanente para hablar con el Registry. Para entrar en CENTRAL, la WS pide un **token caducable** (`POST /api/estaciones/<id>/token`, válido `TOKEN_SEGUNDOS`, 120 s por defecto) que además es **de un solo uso**: CENTRAL lo borra al autenticar.
* **Autenticación WS ↔ CENTRAL sin enviar el token**: el Monitor cifra `AUTENTICAR` usando el token como clave. Si CENTRAL lo descifra, la WS conoce el token. CENTRAL responde con una **clave de sesión AES-256 nueva y única por WS**, cifrada con el propio token.
* **Cifrado simétrico de todos los mensajes WS ↔ CENTRAL** (sockets y topics `ordenes_ws` / `eventos_ws`): **AES-256-GCM** (OpenSSL). Lo elegimos por estas razones:
  * Es un estándar sin vulnerabilidades conocidas.
  * Es rápido.
  * Es *autenticado*: un mensaje modificado, o cifrado con otra clave, se rechaza.
  * El AAD `CANAL|ID_WS` impide reutilizar un mensaje en otro canal o para otra estación.
  * El IV es aleatorio en cada mensaje.
* **Las claves no residen en el código**: se generan con `RAND_bytes` y se guardan en la BD y en memoria. Los secretos de despliegue van en `.env` (no se sube).
* **Revocación** (`revocar WS-01` en CENTRAL): borra la clave y deja la WS FUERA DE SERVICIO hasta que el Monitor se vuelva a autenticar (opción 2).
* **Clave distinta en un extremo**: CENTRAL marca `ERROR_CLAVE` y muestra *"Imposible conectar con WS X. Mensajes no comprensibles"* en su consola, la auditoría y el Front. El Monitor y el Engine muestran *"Mensajes con WM_Central no comprensibles"*. Cuando las claves vuelven a coincidir, todo se recupera solo. Para probarlo:
  * En CENTRAL: `clave_mal WS-01` / `clave_ok WS-01`.
  * En el Monitor: opciones 8 / 9.
* **Auditoría**: `data/auditoria.log` y tabla `AUDITORIA` con *fecha y hora | quién | IP | acción | detalle*. Incluye autenticaciones correctas y fallidas, tokens, fugas, cambios de estado, bloqueos, revocaciones, errores de cifrado, alertas de clima y caídas de Kafka u OpenWeather. La IP del FO es la que declara en su petición (Kafka no da la IP del productor).
* **API_Central**: HTTPS. Solo WM_W, con la cabecera `X-API-Token`, puede enviar alertas. El Front no publica claves (solo una huella SHA-256 de 8 caracteres) ni IPs.
* **Monitor ↔ Engine**: la clave de sesión se pasa por un socket que, por defecto, solo escucha en `127.0.0.1` (`MONITOR_BIND`), así que nunca sale de la máquina de la estación.

## 4. Resiliencia

| Si cae… | Qué pasa | Al volver |
|---|---|---|
| Front | Nada más se ve afectado | Recarga sola cada 2 s |
| API_Central | El riego sigue. El Front muestra *"API_Central no disponible"* y WM_W lo indica y reintenta cada 4 s | Todo se reconecta sin reiniciar nada |
| WM_W / OpenWeather | El riego sigue con la última información de clima. El Front y CENTRAL muestran *"Imposible acceder al clima…"* o *"WM_W no disponible"* | Se recupera en el siguiente ciclo (4 s) |
| WM_Registry | Solo afecta a altas y tokens nuevos. El Monitor muestra *"WM_Registry no responde"* | Basta con repetir la opción |
| WM_Central | Monitor y Engine muestran *"Imposible conectar con WM_Central"*. El Front muestra CENTRAL caída | Las claves siguen en la BD: las WS vuelven solas a su estado (sin reautenticar) en ≤ 5 s |
| Proceso Kafka de CENTRAL | CENTRAL lo relanza automáticamente | — |
| Kafka | CENTRAL y el Front muestran *"Imposible conectar con Kafka"* y el FO avisa al no poder enviar | librdkafka reconecta solo |
| Monitor de una WS | Pasa a DESCONECTADA (gris) a los 15 s | Vuelve a su estado con el primer mensaje |
| Engine de una WS | Pasa a AVERÍA (rojo). Si estaba regando, se corta | Se recupera al reconectar el Engine |
| Riego sin telemetría 15 s | Se cancela y el operario recibe el aviso | — |

## 5. Guía de despliegue

### 5.0 Una sola vez: CI/CD (VS Code → GitHub → Docker Hub → AWS)
1. En GitHub, *Settings → Secrets and variables → Actions*, crear los *secrets* `DOCKER_USERNAME` y `DOCKER_PASSWORD` (un token de Docker Hub).
2. Opcional, para desplegar en la EC2 automáticamente:
   * *Secret* `EC2_SSH_KEY`: el contenido del fichero `.pem`.
   * Variables `EC2_HOST` (IP pública), `EC2_USER` (`ubuntu`) y `EC2_DIR` (por defecto `Prac1-Sd/WaterManagement`).
3. Cada `git push` a `main` compila y sube a Docker Hub `wm_central`, `wm_monitor`, `wm_engine`, `wm_fo` y `wm_python` (pestaña *Actions*).

### 5.1 Nube (EC2 Ubuntu), antes de la corrección
```bash
sudo apt update && sudo apt install -y docker.io docker-compose-v2 git
git clone https://github.com/CarlosGG1/Prac1-Sd.git && cd Prac1-Sd/WaterManagement
cp .env.ejemplo .env && nano .env        # IP_PUBLICA, DOCKERHUB_USER, TOKEN_INTERNO y API_TOKEN (openssl rand -hex 16)
bash certs/generar_certificados.sh <IP_PUBLICA>
sudo docker compose -f compose.nube.yml pull         # o "up -d --build" para compilar en la EC2
sudo docker compose -f compose.nube.yml up -d
sudo bash crear_topics.sh
sudo docker compose -f compose.nube.yml ps           # broker, central, registry, api y front "running"
```
* Menú de CENTRAL: `sudo docker attach central`. Para salir **sin apagarla**: Ctrl+P y luego Ctrl+Q.
  Órdenes: `estado`, `iniciar WS-01 10`, `bloquear WS-01|todas`, `activar WS-01|todas`, `revocar WS-01`, `clave_mal WS-01`, `clave_ok WS-01`, `ayuda`.
* Auditoría: `tail -f data/auditoria.log`. Logs: `sudo docker logs -f central` (o `registry`, `api`, `front`).
* Front: `http://<IP_PUBLICA>:5000` (se puede abrir en tantos navegadores como se quiera).
* Si cambia la IP pública:
  1. Editar `.env`.
  2. Regenerar el certificado.
  3. Volver a copiar `servidor.crt` a los PCs.
  4. Ejecutar `sudo docker compose -f compose.nube.yml up -d --force-recreate`.

Copiar el certificado público a los PCs del laboratorio (nunca `servidor.key`):
```bash
scp -i clave.pem ubuntu@<IP_PUBLICA>:Prac1-Sd/WaterManagement/certs/servidor.crt .
```

### 5.2 PC de laboratorio 2: estaciones (WS)
```bash
docker pull <usuario>/wm_monitor && docker pull <usuario>/wm_engine
mkdir -p certs credenciales && cp servidor.crt certs/

# Terminal 1: Monitor de WS-01
docker run -it --rm --name mon1 --network host \
  -v "$PWD/certs:/certs:ro" -v "$PWD/credenciales:/cred" \
  -e REGISTRY_CERT=/certs/servidor.crt -e CRED_DIR=/cred \
  <usuario>/wm_monitor 5001 <IP_PUBLICA> 8080 WS-01 "Parque Centro"
#   -> opción 1 (alta en el Registry) y opción 2 (token + autenticación en CENTRAL)

# Terminal 2: Engine de WS-01
docker run -it --rm --name eng1 --network host <usuario>/wm_engine <IP_PUBLICA> 9092 127.0.0.1 5001
#   -> i = riego manual | f = finalizar | k = simular fuga | r = reparar
```
Más estaciones: `mon2`/`eng2` con el puerto 5002 y el ID `WS-02`, y así sucesivamente.

### 5.3 PC de laboratorio 1: operarios (FO) y WM_W
```bash
docker pull <usuario>/wm_fo && docker pull <usuario>/wm_python

# Operarios (uno por terminal)
docker run -it --rm --network host <usuario>/wm_fo <IP_PUBLICA> 9092 OP-1
docker run -it --rm --network host <usuario>/wm_fo <IP_PUBLICA> 9092 OP-2 servicios.txt
#   dentro: "WS-01 15" pide riego | "l" estaciones disponibles | "f fichero" | "q" salir
#   fichero propio: añadir  -v "$PWD/mis_servicios:/app"

# WM_W: carpeta con config.json, ciudades.json y servidor.crt
mkdir -p wm_w && cp servidor.crt wm_w/
# crear wm_w/config.json a partir de WM_W/config.ejemplo.json (API key, https://<IP_PUBLICA>:8000, API_TOKEN)
# y wm_w/ciudades.json:  {"WS-01": "Alicante,ES", "WS-02": "Elda,ES"}
docker run -it --rm --network host -v "$PWD/wm_w:/datos" <usuario>/wm_python python WM_W/wm_w.py /datos/config.json
#   menú: c WS-01 Oslo,NO (cambia la ciudad en caliente) | b WS-01 | v | k <api_key> | a <url> | e
```
La versión gratuita de OpenWeather admite 60 consultas por minuto. Con una consulta cada 4 s, eso da para unas 4 ciudades distintas (las WS en la misma ciudad comparten consulta). Para provocar una alerta, se elige una ciudad donde esté lloviendo o por debajo de 0 ºC.

## 6. Guion rápido para la corrección
1. **Despliegue**: nube ya levantada (`ps`), estaciones en el PC 2 y FO + WM_W en el PC 1. Se pueden añadir o parar instancias en cualquier momento.
2. **R1**:
   * Riego desde el FO (manual y con fichero).
   * Riego manual desde el Engine (`i`).
   * Fuga durante el riego (`k`) y reparación (`r`).
   * `bloquear`, `activar` e `iniciar` (una o `todas`) desde CENTRAL.
3. **Clima**: `c WS-01 <ciudad con lluvia o bajo cero>` en WM_W. La WS pasa a FUERA DE SERVICIO (si estaba regando, termina primero). Al volver a una ciudad con buen tiempo, se restaura.
4. **Registry**:
   * Alta y baja, también desde Postman o curl con la cabecera `X-WS-Secreto`.
   * Una WS sin alta → opción 2 → CENTRAL responde `NO_REGISTRADA`.
5. **Tokens**:
   * Opción 6 y, pasados más de `TOKEN_SEGUNDOS`, opción 7 → `TOKEN_CADUCADO`.
   * Repetir la opción 7 tras usar el token → `SIN_TOKEN` (un solo uso).
6. **Cifrado**:
   * `clave_mal WS-01` (o la opción 8 en el Monitor): el error se ve en CENTRAL, Engine, Monitor y Front.
   * `clave_ok` (o la opción 9): se recupera solo.
7. **Revocación**: `revocar WS-01` deja la WS fuera de servicio. La opción 2 del Monitor le da claves nuevas.
8. **Auditoría**: `tail -f data/auditoria.log`.
9. **Resiliencia**: `sudo docker stop api` / `front` / `registry` / `central` / `broker`, o cerrar un Monitor, un Engine o WM_W. Comprobar los mensajes y la recuperación con `docker start`.

## 7. Pendiente / opcional
* Seguridad propia de Kafka (SSL/SASL/ACL) y certificado por WS ante el Registry: son opcionales y no están implementados.
