"""WM_W (Weather Control Office).

Cada 4 segundos consulta en OpenWeather el clima de la ciudad de cada estación y avisa a API_Central:
  PUT    /api/alertas/<ws>   si llueve o hay menos de 0 ºC
  DELETE /api/alertas/<ws>   si el tiempo es favorable
  PUT    /api/meteo          en cada ciclo: si OpenWeather responde o no (y sirve de señal de vida)

Configuración en un ARCHIVO (config.json, ver config.ejemplo.json). Se vuelve a leer en cada ciclo,
así que la API key, la dirección de API_Central o el fichero de ciudades se pueden cambiar sin reiniciar.
Las ciudades están en ciudades.json y también se cambian en caliente, con el menú o editando el fichero.

Uso: python wm_w.py [ruta_config]      (por defecto: config.json junto a este programa, o WM_W_CONFIG)
"""
import json
import os
import sys
import threading
import time

import requests

CARPETA = os.path.dirname(os.path.abspath(__file__))
RUTA_CONFIG = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("WM_W_CONFIG", os.path.join(CARPETA, "config.json"))
URL_CLIMA = "https://api.openweathermap.org/data/2.5/weather"
CADA_SEGUNDOS = 4
LLUVIA = {"Rain", "Drizzle", "Thunderstorm"}  # valores de weather[].main que significan lluvia

cerrojo = threading.Lock()
ultimo_texto = {}  # para escribir en pantalla solo cuando algo cambia


def decir(clave, texto):
    if ultimo_texto.get(clave) != texto:
        ultimo_texto[clave] = texto
        print(texto, flush=True)


def ruta_relativa(ruta):
    """Las rutas del archivo de configuración son relativas a la carpeta de ese archivo."""
    return ruta if os.path.isabs(ruta) else os.path.join(os.path.dirname(os.path.abspath(RUTA_CONFIG)), ruta)


def leer_config():
    try:
        with open(RUTA_CONFIG, encoding="utf-8") as f:
            config = json.load(f)
    except FileNotFoundError:
        config = {}
    except ValueError:
        decir("config", "[WM_W] %s está mal escrito (no es JSON válido): se mantiene la configuración anterior" % RUTA_CONFIG)
        return None
    # Valores por defecto (también se pueden dar con variables de entorno)
    config.setdefault("openweather_api_key", os.environ.get("OPENWEATHER_API_KEY", ""))
    config.setdefault("api_central", os.environ.get("API_URL", "https://127.0.0.1:8000"))
    config.setdefault("api_token", os.environ.get("API_TOKEN", ""))
    config.setdefault("certificado", os.environ.get("API_CERT", "servidor.crt"))
    config.setdefault("ciudades", os.environ.get("CIUDADES", "ciudades.json"))
    config["api_central"] = config["api_central"].rstrip("/")
    return config


def guardar_config_campo(campo, valor):
    try:
        with open(RUTA_CONFIG, encoding="utf-8") as f:
            config = json.load(f)
    except (FileNotFoundError, ValueError):
        config = {}
    config[campo] = valor
    with open(RUTA_CONFIG, "w", encoding="utf-8") as f:
        json.dump(config, f, indent=2, ensure_ascii=False)


def leer_ciudades(config):
    try:
        with open(ruta_relativa(config["ciudades"]), encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return {}
    except ValueError:
        decir("fichero", "[WM_W] %s está mal escrito (no es JSON válido)" % config["ciudades"])
        return None


def guardar_ciudades(config, ciudades):
    with open(ruta_relativa(config["ciudades"]), "w", encoding="utf-8") as f:
        json.dump(ciudades, f, indent=2, ensure_ascii=False)


def verificacion(config):
    """Con HTTPS se verifica el certificado de API_Central (el autofirmado del servidor)."""
    if not config["api_central"].startswith("https"):
        return True
    ruta = ruta_relativa(config["certificado"])
    if not os.path.exists(ruta):
        decir("cert", "[WM_W] No encuentro el certificado %s de API_Central" % ruta)
    return ruta


class ErrorClima(Exception):
    pass


def consultar_clima(config, ciudad):
    """Devuelve (temperatura, descripcion, hay_alerta). Lanza ErrorClima si OpenWeather falla."""
    try:
        r = requests.get(URL_CLIMA, params={"q": ciudad, "appid": config["openweather_api_key"], "units": "metric",
                                            "lang": "es"}, timeout=3)
    except requests.RequestException:
        raise ErrorClima("Imposible acceder al clima. Conexión con OpenWeather no disponible")
    if r.status_code == 401:
        raise ErrorClima("Imposible acceder al clima. API key de OpenWeather no válida")
    if r.status_code == 404:
        raise ErrorClima("Ciudad '%s' no encontrada en OpenWeather" % ciudad)
    if r.status_code != 200:  # sin mostrar la URL: lleva la API key
        raise ErrorClima("Imposible acceder al clima. OpenWeather responde %d" % r.status_code)
    datos = r.json()
    temperatura = float(datos["main"]["temp"])
    descripcion = datos["weather"][0]["description"]
    llueve = any(w["main"] in LLUVIA for w in datos["weather"])
    return temperatura, descripcion, llueve or temperatura < 0


def llamar_api(config, metodo, recurso, cuerpo):
    return requests.request(metodo, "%s/api/%s" % (config["api_central"], recurso),
                            headers={"X-API-Token": config["api_token"]}, json=cuerpo, timeout=8,
                            verify=verificacion(config))


def avisar(config, ws, alerta, ciudad="", temperatura="", descripcion=""):
    r = llamar_api(config, "PUT" if alerta else "DELETE", "alertas/" + ws,
                   {"ciudad": ciudad, "temperatura": temperatura, "descripcion": descripcion})
    if r.status_code == 404:
        decir(ws, "[WM_W] %s todavía no se ha autenticado en CENTRAL" % ws)
        return False
    if r.status_code == 503:
        raise ErrorClima("Imposible conectar con WM_Central (API_Central responde 503)")
    r.raise_for_status()
    return True


def ciclo(anteriores):
    config = leer_config()
    if config is None:
        return anteriores
    if not config["openweather_api_key"]:
        decir("config", "[WM_W] Falta la API key de OpenWeather: ponla en %s o con 'k <clave>'" % RUTA_CONFIG)
    ciudades = leer_ciudades(config)
    if ciudades is None:
        return anteriores

    consultadas = {}  # si varias estaciones están en la misma ciudad se consulta una sola vez
    error_meteo = None
    for ws, ciudad in ciudades.items():
        try:
            if ciudad not in consultadas:
                try:
                    consultadas[ciudad] = consultar_clima(config, ciudad)
                except ErrorClima as ex:
                    consultadas[ciudad] = ex
            if isinstance(consultadas[ciudad], ErrorClima):
                raise consultadas[ciudad]
            temperatura, descripcion, alerta = consultadas[ciudad]
            if avisar(config, ws, alerta, ciudad, round(temperatura, 1), descripcion):
                decir(ws, "[WM_W] %s (%s): %.1f ºC, %s -> %s" % (
                    ws, ciudad, temperatura, descripcion, "ALERTA" if alerta else "tiempo favorable"))
        except ErrorClima as ex:  # sin datos no se cambia nada: se mantiene el último aviso
            error_meteo = error_meteo or str(ex)
            decir(ws, "[WM_W] %s (%s): %s" % (ws, ciudad, ex))
        except requests.RequestException as ex:
            decir(ws, "[WM_W] %s: API_Central no disponible (%s)" % (ws, type(ex).__name__))

    # Estaciones quitadas de la lista: se cancela su posible alerta
    for ws in anteriores - set(ciudades):
        try:
            avisar(config, ws, False)
        except Exception as ex:
            decir(ws, "[WM_W] No se pudo cancelar la alerta de %s: %s" % (ws, ex))
            ciudades[ws] = None  # se reintenta en el siguiente ciclo

    # Estado de OpenWeather para CENTRAL y el Front
    try:
        if error_meteo:
            decir("meteo", "[WM_W] " + error_meteo)
        elif consultadas:
            decir("meteo", "[WM_W] Conexión con OpenWeather disponible")
        llamar_api(config, "PUT", "meteo", {"ok": error_meteo is None,
                                            "detalle": error_meteo or "Conexion con OpenWeather disponible"})
        decir("api", "[WM_W] Conectado con API_Central (%s)" % config["api_central"])
    except requests.RequestException as ex:
        decir("api", "[WM_W] API_Central no disponible (%s): reintentando cada %d s" % (type(ex).__name__, CADA_SEGUNDOS))
    return set(ciudades)


def vigilar():
    anteriores = set()
    while True:
        inicio = time.time()
        with cerrojo:
            try:
                anteriores = ciclo(anteriores)
            except Exception as ex:  # ningún fallo inesperado detiene la vigilancia
                decir("ciclo", "[WM_W] Error inesperado: %s" % ex)
        time.sleep(max(0, CADA_SEGUNDOS - (time.time() - inicio)))


def menu():
    ayuda = ("Menú: c <WS> <ciudad>  asignar/cambiar ciudad (ej: c WS-01 Oslo,NO)\n"
             "      b <WS>           quitar la estación\n"
             "      v                ver las ciudades\n"
             "      k <clave>        cambiar la API key de OpenWeather (se guarda en el archivo)\n"
             "      a <url>          cambiar la dirección de API_Central (ej: a https://1.2.3.4:8000)\n"
             "      e                ver la configuración")
    print(ayuda, flush=True)
    while True:
        try:
            partes = input().strip().split(maxsplit=2)
        except EOFError:  # sin teclado: se sigue vigilando
            threading.Event().wait()
        if not partes:
            continue
        config = leer_config()
        if config is None:
            continue
        with cerrojo:
            ciudades = leer_ciudades(config) or {}
            if partes[0] == "c" and len(partes) == 3:
                ciudades[partes[1]] = partes[2]
                guardar_ciudades(config, ciudades)
                ultimo_texto.pop(partes[1], None)
                print("[WM_W] %s -> %s" % (partes[1], partes[2]))
            elif partes[0] == "b" and len(partes) == 2:
                ciudades.pop(partes[1], None)
                guardar_ciudades(config, ciudades)
                print("[WM_W] %s quitada" % partes[1])
            elif partes[0] == "v":
                print(json.dumps(ciudades, indent=2, ensure_ascii=False))
            elif partes[0] == "k" and len(partes) == 2:
                guardar_config_campo("openweather_api_key", partes[1])
                ultimo_texto.clear()
                print("[WM_W] API key actualizada")
            elif partes[0] == "a" and len(partes) == 2:
                guardar_config_campo("api_central", partes[1])
                ultimo_texto.clear()
                print("[WM_W] API_Central -> %s" % partes[1])
            elif partes[0] == "e":
                oculto = dict(config)
                for campo in ("openweather_api_key", "api_token"):
                    oculto[campo] = (oculto[campo][:4] + "...") if oculto[campo] else "(vacío)"
                print(json.dumps(oculto, indent=2, ensure_ascii=False))
            else:
                print(ayuda)


if __name__ == "__main__":
    print("[WM_W] Configuración: %s" % RUTA_CONFIG, flush=True)
    threading.Thread(target=vigilar, daemon=True).start()
    menu()
