"""Front: web pública con el panel de CENTRAL.

Sirve index.html y reenvía las peticiones /api/... a API_Central (HTTPS, verificando su certificado).
Así el navegador solo habla con el Front y toda la información sale de API_Central.
Si API_Central no responde, devuelve 503 y la página lo muestra.

Variables: API_URL (https://127.0.0.1:8000)  API_CERT (certs/servidor.crt)  FRONT_PORT (5000)
"""
import os

import requests
from flask import Flask, Response, jsonify, send_from_directory

CARPETA = os.path.dirname(os.path.abspath(__file__))
API_URL = os.environ.get("API_URL", "https://127.0.0.1:8000").rstrip("/")
API_CERT = os.environ.get("API_CERT", "certs/servidor.crt")
RECURSOS = {"estaciones", "operarios", "riegos", "alertas", "mensajes", "sistema"}  # solo lectura

app = Flask(__name__)


@app.get("/")
def portada():
    return send_from_directory(CARPETA, "index.html")


@app.get("/api/<recurso>")
def api(recurso):
    if recurso not in RECURSOS:
        return jsonify({"error": "Recurso no disponible"}), 404
    try:
        r = requests.get("%s/api/%s" % (API_URL, recurso), timeout=4,
                         verify=API_CERT if API_URL.startswith("https") else True)
    except requests.RequestException:
        return jsonify({"error": "API_Central no disponible"}), 503
    return Response(r.content, status=r.status_code, content_type="application/json")


if __name__ == "__main__":
    import logging
    logging.getLogger("werkzeug").setLevel(logging.WARNING)
    puerto = int(os.environ.get("FRONT_PORT", "5000"))
    print("[Front] http://0.0.0.0:%d  ->  %s" % (puerto, API_URL), flush=True)
    app.run(host="0.0.0.0", port=puerto, threaded=True)
