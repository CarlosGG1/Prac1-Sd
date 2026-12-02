"""WM_Registry: alta, baja y credenciales de las estaciones (API REST sobre HTTPS).

  POST   /api/estaciones                      ALTA     {"id": "WS-01", "ubicacion": "..."} -> {"secreto": "..."}
  GET    /api/estaciones/<id>                 consulta del registro
  PUT    /api/estaciones/<id>                 modifica la ubicación
  DELETE /api/estaciones/<id>                 BAJA
  POST   /api/estaciones/<id>/token           TOKEN caducable (un solo uso) para autenticarse en CENTRAL
  POST   /api/estaciones/<id>/autenticacion   comprueba la credencial

Salvo el ALTA, todas exigen la cabecera X-WS-Secreto con la credencial de ESA estación, así que se
pueden usar desde cualquier cliente que se autentique (el Monitor, Postman, curl...).

Credenciales:
  - SECRETO: credencial permanente de la estación ante el Registry (la recibe en el alta).
  - TOKEN:   credencial caducable (TOKEN_SEGUNDOS, 120 por defecto) y de un solo uso que la estación
             presenta a CENTRAL. CENTRAL la consume al autenticar y entrega la clave de sesión.
"""
import hmac
import os
import re
import secrets
import sys
import time

sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "common"))
from flask import Flask, jsonify, request

import wm_bd
from wm_bd import auditar, consultar, ejecutar

app = Flask(__name__)
ID_VALIDO = re.compile(r"[A-Za-z0-9_-]{1,30}")
TOKEN_SEGUNDOS = int(os.environ.get("TOKEN_SEGUNDOS", "120"))


def error(texto, codigo):
    return jsonify({"error": texto}), codigo


def limpiar_ubicacion(texto):
    """'#' y '|' separan campos en nuestros protocolos: no se admiten."""
    return re.sub(r"[#|\r\n]+", " ", str(texto or "")).strip()[:80]


def estacion_autenticada(ws):
    """Devuelve la fila de la estación si la credencial es correcta; si no, None (y lo audita)."""
    filas = consultar("SELECT * FROM CREDENCIALES WHERE ID = ?", (ws,))
    enviado = request.headers.get("X-WS-Secreto", "")
    # compare_digest tarda lo mismo acierte o falle: no da pistas a un atacante
    if filas and hmac.compare_digest(filas[0]["SECRETO"].encode(), enviado.encode()):
        return filas[0]
    auditar(ws, request.remote_addr, "AUTENTICACION_FALLIDA", "Registry: %s %s" % (request.method, request.path))
    return None


@app.route("/api/estaciones", methods=["POST"])
def alta():
    datos = request.get_json(silent=True) or {}
    ws = str(datos.get("id", "")).strip()
    ubicacion = limpiar_ubicacion(datos.get("ubicacion"))
    if not ID_VALIDO.fullmatch(ws) or ws in ("LOCAL", "CENTRAL") or not ubicacion:
        return error("Hacen falta un id valido y una ubicacion", 400)
    secreto = secrets.token_hex(32)  # 256 bits aleatorios
    # ID como clave primaria + INSERT OR IGNORE: nadie puede volver a dar de alta (suplantar) un ID existente
    if ejecutar("INSERT OR IGNORE INTO CREDENCIALES(ID, UBICACION, SECRETO, FECHA_ALTA) VALUES(?,?,?,?)",
                (ws, ubicacion, secreto, time.strftime("%Y-%m-%d %H:%M:%S"))) != 1:
        auditar(ws, request.remote_addr, "ALTA_RECHAZADA", "El ID ya esta registrado")
        return error("La estacion ya esta dada de alta", 409)
    auditar(ws, request.remote_addr, "ALTA", "Registrada en " + ubicacion)
    return jsonify({"id": ws, "secreto": secreto}), 201


@app.route("/api/estaciones/<ws>", methods=["GET"])
def consulta(ws):
    fila = estacion_autenticada(ws)
    if not fila:
        return error("Credencial no valida", 401)
    vigente = bool(fila["TOKEN"]) and fila["TOKEN_EXPIRA"] >= time.time()
    return jsonify({"id": ws, "ubicacion": fila["UBICACION"], "fecha_alta": fila["FECHA_ALTA"],
                    "token_vigente": vigente})


@app.route("/api/estaciones/<ws>", methods=["PUT"])
def modificar(ws):
    if not estacion_autenticada(ws):
        return error("Credencial no valida", 401)
    ubicacion = limpiar_ubicacion((request.get_json(silent=True) or {}).get("ubicacion"))
    if not ubicacion:
        return error("Falta la ubicacion", 400)
    ejecutar("UPDATE CREDENCIALES SET UBICACION = ? WHERE ID = ?", (ubicacion, ws))
    if consultar("SELECT 1 FROM sqlite_master WHERE name = 'ESTACIONES'"):
        ejecutar("UPDATE ESTACIONES SET UBICACION = ? WHERE ID = ?", (ubicacion, ws))
    auditar(ws, request.remote_addr, "MODIFICACION", "Nueva ubicacion: " + ubicacion)
    return jsonify({"id": ws, "ubicacion": ubicacion})


@app.route("/api/estaciones/<ws>", methods=["DELETE"])
def baja(ws):
    if not estacion_autenticada(ws):
        return error("Credencial no valida", 401)
    hay_central = bool(consultar("SELECT 1 FROM sqlite_master WHERE name = 'ESTACIONES'"))
    if hay_central and consultar("SELECT 1 FROM ESTACIONES WHERE ID = ? AND ESTADO = 'WATERING'", (ws,)):
        return error("No se puede dar de baja mientras esta regando", 409)
    ejecutar("DELETE FROM CREDENCIALES WHERE ID = ?", (ws,))
    if hay_central:  # sin alta no puede conservar la clave de sesión
        ejecutar("DELETE FROM ESTACIONES WHERE ID = ?", (ws,))
    auditar(ws, request.remote_addr, "BAJA", "Estacion dada de baja")
    return jsonify({"id": ws, "baja": True})


@app.route("/api/estaciones/<ws>/token", methods=["POST"])
def token(ws):
    """Entrega un token nuevo (anula el anterior). Caduca a los TOKEN_SEGUNDOS y solo sirve una vez."""
    if not estacion_autenticada(ws):
        return error("Credencial no valida", 401)
    nuevo = secrets.token_hex(32)
    expira = int(time.time()) + TOKEN_SEGUNDOS
    ejecutar("UPDATE CREDENCIALES SET TOKEN = ?, TOKEN_EXPIRA = ? WHERE ID = ?", (nuevo, expira, ws))
    auditar(ws, request.remote_addr, "TOKEN_EMITIDO", "Token caducable emitido (valido %d s)" % TOKEN_SEGUNDOS)
    return jsonify({"id": ws, "token": nuevo, "expira": expira, "valido_segundos": TOKEN_SEGUNDOS})


@app.route("/api/estaciones/<ws>/autenticacion", methods=["POST"])
def autenticacion(ws):
    if not estacion_autenticada(ws):
        return error("Credencial no valida", 401)
    auditar(ws, request.remote_addr, "CREDENCIAL_OK", "Credencial comprobada en el Registry")
    return jsonify({"id": ws, "autenticada": True})


if __name__ == "__main__":
    wm_bd.preparar_tablas()
    certificado = os.environ.get("TLS_CERT", "certs/servidor.crt")
    clave_privada = os.environ.get("TLS_KEY", "certs/servidor.key")
    puerto = int(os.environ.get("REGISTRY_PORT", "8443"))
    print("[Registry] HTTPS en el puerto %d (BD: %s, tokens de %d s)" % (puerto, wm_bd.DB_PATH, TOKEN_SEGUNDOS), flush=True)
    # ssl_context: el servidor SOLO habla HTTPS (TLS)
    app.run(host="0.0.0.0", port=puerto, ssl_context=(certificado, clave_privada), threaded=True)
