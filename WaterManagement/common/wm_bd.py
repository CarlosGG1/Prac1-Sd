"""Acceso a la base de datos compartida (central.db) y a la auditoría. Lo usan WM_Registry y API_Central."""
import os
import sqlite3
import time

DB_PATH = os.environ.get("DB_PATH", "central.db")


def conectar():
    conn = sqlite3.connect(DB_PATH, timeout=2)  # espera 2 s si otro proceso está escribiendo
    conn.row_factory = sqlite3.Row
    return conn


def consultar(sql, parametros=()):
    """SELECT con parámetros '?' (evita la inyección SQL). Devuelve una lista de diccionarios."""
    conn = conectar()
    try:
        return [dict(f) for f in conn.execute(sql, parametros).fetchall()]
    finally:
        conn.close()


def ejecutar(sql, parametros=()):
    """INSERT/UPDATE/DELETE. Devuelve el número de filas cambiadas."""
    conn = conectar()
    try:
        with conn:  # commit si todo va bien, rollback si hay error
            return conn.execute(sql, parametros).rowcount
    finally:
        conn.close()


def preparar_tablas():
    """Crea las tablas compartidas por si este módulo arranca antes que CENTRAL."""
    ejecutar("CREATE TABLE IF NOT EXISTS CREDENCIALES(ID TEXT PRIMARY KEY NOT NULL, UBICACION TEXT NOT NULL,"
             "SECRETO TEXT NOT NULL, FECHA_ALTA TEXT NOT NULL)")
    for columna in ("TOKEN TEXT NOT NULL DEFAULT ''", "TOKEN_EXPIRA INTEGER NOT NULL DEFAULT 0"):
        try:
            ejecutar("ALTER TABLE CREDENCIALES ADD COLUMN " + columna)
        except sqlite3.OperationalError:
            pass  # la columna ya existe
    ejecutar("CREATE TABLE IF NOT EXISTS AUDITORIA(N INTEGER PRIMARY KEY AUTOINCREMENT, FECHA TEXT NOT NULL,"
             "ACTOR TEXT NOT NULL, IP TEXT NOT NULL, ACCION TEXT NOT NULL, DETALLE TEXT NOT NULL)")
    ejecutar("CREATE TABLE IF NOT EXISTS SISTEMA(CLAVE TEXT PRIMARY KEY NOT NULL, VALOR TEXT, HORA INTEGER)")


def auditar(actor, ip, accion, detalle):
    """Mismo formato que la auditoría de CENTRAL: fecha | actor | ip | acción | detalle."""
    limpiar = lambda t: str(t).replace("\n", " ").replace("\r", " ").replace("|", " ")
    fila = (time.strftime("%Y-%m-%d %H:%M:%S"), limpiar(actor), limpiar(ip or "desconocida"), accion, limpiar(detalle))
    ruta_log = os.path.join(os.path.dirname(os.path.abspath(DB_PATH)), "auditoria.log")
    with open(ruta_log, "a", encoding="utf-8") as f:
        f.write(" | ".join(fila) + "\n")
    ejecutar("INSERT INTO AUDITORIA(FECHA, ACTOR, IP, ACCION, DETALLE) VALUES(?,?,?,?,?)", fila)
