"""API_Central: API REST del sistema (HTTPS).

  Consulta (la usa el Front):
    GET /api/estaciones        GET /api/estaciones/<id>
    GET /api/operarios         GET /api/riegos          (riegos en curso)
    GET /api/alertas           GET /api/mensajes        (sucesos, errores y avisos de WM_W)
    GET /api/sistema           estado de CENTRAL, Kafka, WM_W y OpenWeather

  Solo WM_W (cabecera X-API-Token):
    PUT    /api/alertas/<id>   hay alerta de clima en la zona de la estación
    DELETE /api/alertas/<id>   no hay alerta (o se cancela)
    PUT    /api/meteo          estado de WM_W y de la conexión con OpenWeather {"ok": true|false, "detalle": "..."}

API_Central LEE la base de datos pero NO decide nada sobre las estaciones: los avisos de WM_W se los
pasa a WM_Central por socket (con TOKEN_INTERNO) y es CENTRAL quien cambia estados y envía órdenes.
"""
import hashlib
import hmac
import os
import re
import socket
import sqlite3
import sys
import time

sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common"))
from flask import Flask, jsonify, request

import wm_bd
from wm_bd import auditar, consultar

app = Flask(__name__)
API_TOKEN = os.environ.get("API_TOKEN", "")
TOKEN_INTERNO = os.environ.get("TOKEN_INTERNO", "")
CENTRAL = ("127.0.0.1", int(os.environ.get("CENTRAL_PORT", "8080")))  # misma máquina que CENTRAL
ID_VALIDO = re.compile(r"[A-Za-z0-9_-]{1,30}")
SEGUNDOS_SIN_INFORME = 15  # WM_W informa cada 4 s; 15 s sin noticias = WM_W caído


def hablar_con_central(trama):
    """Envía una trama a CENTRAL y devuelve la respuesta. Lanza OSError si CENTRAL no responde."""
    with socket.create_connection(CENTRAL, timeout=3) as s:
        s.sendall(trama.encode())
        return s.recv(256).decode("utf-8", "replace")


def leer_estaciones(ws=None):
    # Se parte de CREDENCIALES para ver también las estaciones con alta que aún no se han autenticado
    filtro = (" WHERE C.ID = ?" if ws else "") + " ORDER BY C.ID"
    try:
        filas = consultar(
            "SELECT C.ID, C.UBICACION, C.FECHA_ALTA, C.TOKEN AS TOKEN_REG, C.TOKEN_EXPIRA, E.ESTADO, E.CAUDAL,"
            " E.VOLUMEN, E.OPERARIO, E.CLAVE_SESION, E.BLOQUEADA, E.ALERTA_CLIMA, E.CIUDAD, E.TEMPERATURA,"
            " E.CLIMA, E.ERROR_CLAVE, E.IP FROM CREDENCIALES C LEFT JOIN ESTACIONES E ON E.ID = C.ID" + filtro,
            (ws,) if ws else ())
    except sqlite3.OperationalError:  # CENTRAL todavía no ha creado sus tablas
        filas = [dict(f, ESTADO=None) for f in consultar(
            "SELECT ID, UBICACION, FECHA_ALTA, TOKEN AS TOKEN_REG, TOKEN_EXPIRA FROM CREDENCIALES C" + filtro,
            (ws,) if ws else ())]
    ahora = time.time()
    salida = []
    for f in filas:
        clave = f.get("CLAVE_SESION") or ""
        token_pendiente = bool(f.get("TOKEN_REG")) and (f.get("TOKEN_EXPIRA") or 0) >= ahora
        salida.append({
            "id": f["ID"], "ubicacion": f["UBICACION"], "fecha_alta": f["FECHA_ALTA"],
            "estado": f.get("ESTADO") or "DISCONNECTED",
            "activa": f.get("ESTADO") in ("AVAILABLE", "WATERING"),
            "autenticada": bool(clave),
            # NUNCA se publica la clave: solo una huella (hash) para ver que existe y cuándo cambia
            "token": hashlib.sha256(clave.encode()).hexdigest()[:8] if clave else None,
            "token_registry": ("pendiente, caduca en %d s" % (f["TOKEN_EXPIRA"] - ahora)) if token_pendiente else None,
            "error_clave": bool(f.get("ERROR_CLAVE")),
            "caudal": f.get("CAUDAL") or 0, "volumen": f.get("VOLUMEN") or 0, "operario": f.get("OPERARIO") or "",
            "bloqueada": bool(f.get("BLOQUEADA")), "alerta_clima": bool(f.get("ALERTA_CLIMA")),
            "ciudad": f.get("CIUDAD") or "", "temperatura": f.get("TEMPERATURA"), "clima": f.get("CLIMA") or "",
        })
    return salida


@app.get("/api/estaciones")
def estaciones():
    return jsonify(leer_estaciones())


@app.get("/api/estaciones/<ws>")
def estacion(ws):
    lista = leer_estaciones(ws)
    return jsonify(lista[0]) if lista else (jsonify({"error": "No existe"}), 404)


@app.get("/api/operarios")
def operarios():
    try:
        return jsonify(consultar("SELECT ID AS id, ESTADO AS estado, MENSAJE AS mensaje, "
                                 "datetime(ULTIMA_ACT, 'unixepoch', 'localtime') AS ultima_actividad FROM OPERARIOS ORDER BY ID"))
    except sqlite3.OperationalError:
        return jsonify([])


@app.get("/api/riegos")
def riegos():
    try:
        return jsonify(consultar("SELECT ID AS estacion, OPERARIO AS operario, CAUDAL AS caudal, VOLUMEN AS volumen "
                                 "FROM ESTACIONES WHERE ESTADO = 'WATERING' ORDER BY ID"))
    except sqlite3.OperationalError:
        return jsonify([])


@app.get("/api/alertas")
def alertas():
    return jsonify([e for e in leer_estaciones() if e["alerta_clima"]])


@app.get("/api/mensajes")
def mensajes():
    # Sin la IP: esta información se muestra en una web pública. La auditoría completa está en auditoria.log
    return jsonify(consultar("SELECT FECHA AS fecha, ACTOR AS actor, ACCION AS accion, DETALLE AS detalle "
                             "FROM AUDITORIA ORDER BY N DESC LIMIT 60"))


@app.get("/api/sistema")
def sistema():
    """Estado de cada componente, para que el Front muestre las caídas y los errores."""
    ahora = int(time.time())
    valores = {f["CLAVE"]: f for f in consultar("SELECT CLAVE, VALOR, HORA FROM SISTEMA")}

    try:
        central_ok = hablar_con_central("PING#%s#-" % TOKEN_INTERNO) == "STATUS#OK"
        central = {"ok": central_ok, "detalle": "Operativa" if central_ok else "Responde con error"}
    except OSError:
        central = {"ok": False, "detalle": "Imposible conectar con WM_Central"}

    k = valores.get("KAFKA")
    if not central["ok"] or not k or ahora - (k["HORA"] or 0) > SEGUNDOS_SIN_INFORME:
        kafka = {"ok": None, "detalle": "Desconocido (CENTRAL no informa)"}
    else:
        kafka = {"ok": k["VALOR"] == "OK",
                 "detalle": "Operativo" if k["VALOR"] == "OK" else "Imposible conectar con Kafka"}

    m = valores.get("METEO")
    if not m or ahora - (m["HORA"] or 0) > SEGUNDOS_SIN_INFORME:
        hace = ("hace %d s" % (ahora - m["HORA"])) if m else "nunca"
        wm_w = {"ok": False, "detalle": "WM_W no disponible (ultimo informe: %s)" % hace}
        meteo = {"ok": None, "detalle": "Desconocido (WM_W no informa)"}
    else:
        wm_w = {"ok": True, "detalle": "Operativo"}
        ok = m["VALOR"].startswith("OK")
        meteo = {"ok": ok, "detalle": m["VALOR"][3:] or ("Disponible" if ok else "Error")}

    return jsonify({"hora": time.strftime("%H:%M:%S"), "api_central": {"ok": True, "detalle": "Operativa"},
                    "central": central, "kafka": kafka, "wm_w": wm_w, "openweather": meteo})


def limpiar(texto, largo=60):
    return re.sub(r"[#|\r\n]+", " ", str(texto))[:largo]


def token_valido():
    if API_TOKEN and hmac.compare_digest(request.headers.get("X-API-Token", "").encode(), API_TOKEN.encode()):
        return True
    auditar("DESCONOCIDO", request.remote_addr, "ACCESO_DENEGADO", "API_Central: %s %s" % (request.method, request.path))
    return False


def avisar_central(ws, alerta):
    """Pasa el aviso de clima a CENTRAL:  CLIMA#token#ws|alerta|temperatura|ciudad|descripcion"""
    if not token_valido():
        return jsonify({"error": "Token no valido"}), 401
    if not ID_VALIDO.fullmatch(ws):
        return jsonify({"error": "ID no valido"}), 400
    d = request.get_json(silent=True) or {}
    trama = "CLIMA#%s#%s|%d|%s|%s|%s" % (TOKEN_INTERNO, ws, alerta, limpiar(d.get("temperatura", "")),
                                         limpiar(d.get("ciudad", "")), limpiar(d.get("descripcion", "")))
    try:
        r = hablar_con_central(trama)
    except OSError:
        return jsonify({"error": "Imposible conectar con WM_Central"}), 503
    if r == "STATUS#OK":
        return jsonify({"estacion": ws, "alerta": bool(alerta)})
    return jsonify({"error": r}), 404 if "DESCONOCIDA" in r else 502


@app.put("/api/alertas/<ws>")
def activar_alerta(ws):
    return avisar_central(ws, 1)


@app.delete("/api/alertas/<ws>")
def cancelar_alerta(ws):
    return avisar_central(ws, 0)


@app.put("/api/meteo")
def meteo():
    """WM_W informa cada ciclo de si puede acceder a OpenWeather (también es su señal de vida)."""
    if not token_valido():
        return jsonify({"error": "Token no valido"}), 401
    d = request.get_json(silent=True) or {}
    trama = "METEO#%s#%s|%s" % (TOKEN_INTERNO, "OK" if d.get("ok") else "KO", limpiar(d.get("detalle", ""), 200))
    try:
        r = hablar_con_central(trama)
    except OSError:
        return jsonify({"error": "Imposible conectar con WM_Central"}), 503
    return (jsonify({"ok": True}), 200) if r == "STATUS#OK" else (jsonify({"error": r}), 502)


if __name__ == "__main__":
    import logging
    logging.getLogger("werkzeug").setLevel(logging.WARNING)
    wm_bd.preparar_tablas()
    puerto = int(os.environ.get("API_PORT", "8000"))
    certificado = os.environ.get("TLS_CERT", "certs/servidor.crt")
    clave_privada = os.environ.get("TLS_KEY", "certs/servidor.key")
    if os.path.exists(certificado) and os.path.exists(clave_privada):
        print("[API_Central] HTTPS en el puerto %d" % puerto, flush=True)
        app.run(host="0.0.0.0", port=puerto, threaded=True, ssl_context=(certificado, clave_privada))
    else:
        print("[API_Central] AVISO: no hay certificado (%s): se arranca en HTTP" % certificado, flush=True)
        app.run(host="0.0.0.0", port=puerto, threaded=True)
