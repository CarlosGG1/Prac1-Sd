/*
 * WM_Central (sistema central) - Release 2
 *
 * Uso: WM_Central <Puerto_Escucha> <IP_Broker> <Puerto_Broker>
 * Ej.: WM_Central 8080 127.0.0.1 9092
 *
 * Variables de entorno: TOKEN_INTERNO (secreto compartido con API_Central)
 *
 * Procesos:
 *  1) Padre: servidor de SOCKETS (un proceso hijo por conexión). Tramas admitidas:
 *       AUTH#ID#<"AUTENTICAR" cifrado con el TOKEN caducable del Registry>  -> devuelve la clave de sesión
 *       SEC#ID#<cifrado con la clave de sesión>   dentro: ESTADO#OK|KO..., ALERTA#texto, RECUPERADA#texto
 *       CLIMA#TOKEN_INTERNO#ws|alerta|temp|ciudad|desc     (de API_Central, solo desde 127.0.0.1)
 *       METEO#TOKEN_INTERNO#OK|texto  o  KO|texto          (estado de WM_W/OpenWeather, vía API_Central)
 *       PING#TOKEN_INTERNO#-                               (comprobación de vida, vía API_Central)
 *  2) Hijo "kafka": consume peticiones_riego (FO, en claro) y eventos_ws (WS, cifrados), vigila
 *     las estaciones y el broker cada 5 s. Si muere, el padre lo vuelve a lanzar.
 *  3) Hijo "admin": menú de teclado (solo si hay terminal).
 *
 * Estados de una WS: AVAILABLE, WATERING, KO, OUT_OF_SERVICE, DISCONNECTED.
 * Además, ERROR_CLAVE = 1 indica que llegan mensajes de esa WS que no se pueden descifrar.
 */
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#include <stdio.h>
#include <stdarg.h>
#include <unistd.h>
#include <string.h>
#include <signal.h>
#include <time.h>

#include <sqlite3.h>
#include "wm_kafka.h"
#include "wm_crypto.h"
#include "wm_auditoria.h"

/* Estado al que vuelve una estación cuando queda libre: si está bloqueada, con alerta de clima
 * o sin clave de sesión no puede estar disponible. Se define en un único sitio. */
#define SQL_REPOSO "(CASE WHEN BLOQUEADA = 1 OR ALERTA_CLIMA = 1 OR CLAVE_SESION = '' " \
                   "THEN 'OUT_OF_SERVICE' ELSE 'AVAILABLE' END)"

#define SEGUNDOS_SIN_TELEMETRIA 15 /* riego sin datos de caudal durante 15 s: se cancela */
#define SEGUNDOS_SIN_LATIDO     15 /* Monitor sin señales de vida 15 s: DISCONNECTED (manda ESTADO cada 5 s) */
#define MAX_ESTACIONES 100

#define ROJO     "\033[0;31m"
#define VERDE    "\033[0;32m"
#define AMARILLO "\033[0;33m"
#define AZUL     "\033[0;34m"
#define CIAN     "\033[0;36m"
#define NORMAL   "\033[0m"

char *broker_ip;
char *broker_puerto;

pid_t hijo_kafka; /* proceso que consume Kafka */
pid_t hijo_admin; /* proceso del menú de teclado */
int s;            /* socket de escucha */

/* ======================= BASE DE DATOS ======================= */

/* Ejecuta INSERT/UPDATE/DELETE. Devuelve las filas cambiadas o -1 si hay error. */
int ejecutar_sql_conf(const char *sql, int silencioso)
{
    sqlite3 *db;
    char *err_msg = NULL;
    int cambios;

    if (sqlite3_open("central.db", &db) != SQLITE_OK)
    {
        fprintf(stderr, ROJO "Error abriendo BD: %s" NORMAL "\n", sqlite3_errmsg(db));
        sqlite3_close(db);
        return -1;
    }
    /* Varios procesos usan la BD a la vez: si está bloqueada se espera hasta 2 s en vez de fallar */
    sqlite3_busy_timeout(db, 2000);

    if (sqlite3_exec(db, sql, NULL, NULL, &err_msg) != SQLITE_OK)
    {
        if (!silencioso) fprintf(stderr, ROJO "Error SQL: %s" NORMAL "\n", err_msg);
        sqlite3_free(err_msg);
        cambios = -1;
    }
    else
        cambios = sqlite3_changes(db);

    sqlite3_close(db);
    return cambios;
}

int ejecutar_sql(const char *sql)
{
    return ejecutar_sql_conf(sql, 0);
}

/* UPDATE/INSERT con formato de SQLite (%Q escapa el texto y evita inyección SQL). Devuelve filas cambiadas. */
int actualizar(const char *formato, ...)
{
    va_list args;
    va_start(args, formato);
    char *sql = sqlite3_vmprintf(formato, args);
    va_end(args);
    int cambios = ejecutar_sql(sql);
    sqlite3_free(sql);
    return cambios;
}

/* Ejecuta una consulta que devuelve un único texto. Devuelve 1 si hay resultado. */
int consultar_texto(const char *sql, char *salida, int tam)
{
    sqlite3 *db;
    sqlite3_stmt *st;
    int hay = 0;

    salida[0] = '\0';
    if (sqlite3_open("central.db", &db) != SQLITE_OK) { sqlite3_close(db); return 0; }
    sqlite3_busy_timeout(db, 2000);
    if (sqlite3_prepare_v2(db, sql, -1, &st, NULL) == SQLITE_OK)
    {
        if (sqlite3_step(st) == SQLITE_ROW)
        {
            const unsigned char *v = sqlite3_column_text(st, 0);
            snprintf(salida, tam, "%s", v ? (const char *)v : "");
            hay = 1;
        }
        sqlite3_finalize(st);
    }
    sqlite3_close(db);
    return hay;
}

/* Lee un campo de una tabla para un ID. 'tabla' y 'campo' son siempre constantes del programa. */
int campo_de(const char *tabla, const char *id, const char *campo, char *salida, int tam)
{
    char *sql = sqlite3_mprintf("SELECT %s FROM %s WHERE ID = %Q;", campo, tabla, id);
    int hay = consultar_texto(sql, salida, tam);
    sqlite3_free(sql);
    return hay;
}

int campo_estacion(const char *id, const char *campo, char *salida, int tam)
{
    return campo_de("ESTACIONES", id, campo, salida, tam);
}

/* Lee el estado y el operario de una estación. Devuelve 1 si existe y 0 si no. */
int obtener_estacion(const char *id, char *estado, int tam_estado, char *operario, int tam_operario)
{
    if (!campo_estacion(id, "ESTADO", estado, tam_estado)) return 0;
    campo_estacion(id, "IFNULL(OPERARIO, '')", operario, tam_operario);
    return 1;
}

/* Guarda un valor en la tabla SISTEMA (estado de Kafka, de WM_W...). Lo lee API_Central. */
void sistema_poner(const char *clave, const char *valor)
{
    actualizar("INSERT OR REPLACE INTO SISTEMA(CLAVE, VALOR, HORA) VALUES(%Q, %Q, %ld);", clave, valor, (long)time(NULL));
}

void inicializar_bd()
{
    if (ejecutar_sql("CREATE TABLE IF NOT EXISTS ESTACIONES("
                     "ID TEXT PRIMARY KEY NOT NULL, UBICACION TEXT NOT NULL, ESTADO TEXT NOT NULL,"
                     "CAUDAL REAL DEFAULT 0, VOLUMEN REAL DEFAULT 0, OPERARIO TEXT DEFAULT '', ULTIMA_ACT INTEGER DEFAULT 0);") < 0)
    {
        fprintf(stderr, ROJO "No se puede crear la base de datos central.db" NORMAL "\n");
        exit(EXIT_FAILURE);
    }
    printf(VERDE "[BD] Tabla ESTACIONES lista." NORMAL "\n");

    /* Columnas añadidas en versiones posteriores: si ya existen, el ALTER falla y se ignora */
    const char *columnas[] = {
        "ULTIMO_LATIDO INTEGER DEFAULT 0", "IP TEXT DEFAULT ''", "CLAVE_SESION TEXT NOT NULL DEFAULT ''",
        "BLOQUEADA INTEGER NOT NULL DEFAULT 0", "ALERTA_CLIMA INTEGER NOT NULL DEFAULT 0", "CIUDAD TEXT DEFAULT ''",
        "TEMPERATURA REAL", "CLIMA TEXT DEFAULT ''", "ERROR_CLAVE INTEGER NOT NULL DEFAULT 0",
        "CLAVE_RESPALDO TEXT NOT NULL DEFAULT ''"};
    for (size_t i = 0; i < sizeof(columnas) / sizeof(columnas[0]); i++)
    {
        char *sql = sqlite3_mprintf("ALTER TABLE ESTACIONES ADD COLUMN %s;", columnas[i]);
        ejecutar_sql_conf(sql, 1);
        sqlite3_free(sql);
    }

    /* CREDENCIALES la escribe WM_Registry (alta y token caducable); CENTRAL la lee al autenticar */
    ejecutar_sql("CREATE TABLE IF NOT EXISTS CREDENCIALES("
                 "ID TEXT PRIMARY KEY NOT NULL, UBICACION TEXT NOT NULL, SECRETO TEXT NOT NULL, FECHA_ALTA TEXT NOT NULL);");
    ejecutar_sql_conf("ALTER TABLE CREDENCIALES ADD COLUMN TOKEN TEXT NOT NULL DEFAULT '';", 1);
    ejecutar_sql_conf("ALTER TABLE CREDENCIALES ADD COLUMN TOKEN_EXPIRA INTEGER NOT NULL DEFAULT 0;", 1);
    ejecutar_sql("CREATE TABLE IF NOT EXISTS OPERARIOS("
                 "ID TEXT PRIMARY KEY NOT NULL, IP TEXT DEFAULT '', ESTADO TEXT DEFAULT 'LIBRE',"
                 "MENSAJE TEXT DEFAULT '', ULTIMA_ACT INTEGER DEFAULT 0);");
    ejecutar_sql("CREATE TABLE IF NOT EXISTS SISTEMA(CLAVE TEXT PRIMARY KEY NOT NULL, VALOR TEXT, HORA INTEGER);");
    ejecutar_sql(SQL_TABLA_AUDITORIA);

    /* Al arrancar no se conoce el estado real de ninguna estación: todas DISCONNECTED hasta que
     * su Monitor dé señales de vida. Las claves de sesión se conservan, así que no hace falta
     * volver a autenticarlas tras un reinicio de CENTRAL. */
    if (ejecutar_sql("UPDATE ESTACIONES SET ESTADO = 'DISCONNECTED', CAUDAL = 0, OPERARIO = '' WHERE ESTADO <> 'OUT_OF_SERVICE';") >= 0)
        printf(AMARILLO "[BD] Estaciones registradas marcadas como DISCONNECTED hasta que reconecten." NORMAL "\n");
}

/* Auditoría de un evento de una estación: la IP es la última desde la que habló su Monitor */
void auditar_ws(const char *ws, const char *accion, const char *detalle)
{
    char ip[64];
    campo_estacion(ws, "IP", ip, sizeof(ip));
    auditar(ws, ip, accion, "%s", detalle);
}

/* ======================= KAFKA: ENVÍO ======================= */

/* Con 'rk' usa ese productor; con NULL crea uno temporal (procesos hijo del servidor de sockets) */
int publicar(rd_kafka_t *rk, const char *topic, const char *clave, const char *mensaje)
{
    if (rk) return kafka_publicar(rk, topic, clave, mensaje);
    return kafka_publicar_una_vez(broker_ip, broker_puerto, topic, clave, mensaje);
}

/* Cifra una orden con la clave de sesión de ESA estación y la publica en ordenes_ws */
void enviar_a_ws(rd_kafka_t *rk, const char *ws, const char *orden)
{
    char clave[WM_TAM_HEX], aad[80], cifrado[WM_MAX_CIFRADO];

    campo_estacion(ws, "CLAVE_SESION", clave, sizeof(clave));
    snprintf(aad, sizeof(aad), "ORDEN|%s", ws);
    if (wm_cifrar(clave, aad, orden, cifrado, sizeof(cifrado)) != 0)
    {
        printf("[CIFRADO] %s no tiene clave: no se le envía la orden %s\n", ws, orden);
        return;
    }
    if (publicar(rk, TOPIC_ORDENES, ws, cifrado) != 0)
        printf(ROJO "[KAFKA] No se pudo enviar la orden a %s (Kafka no disponible)" NORMAL "\n", ws);
}

/* Mensaje al operario (topic notificaciones_fo): operario#TIPO#texto */
void notificar_fo(rd_kafka_t *rk, const char *operario, const char *tipo, const char *texto)
{
    char mensaje[512];
    const char *estado = NULL;

    snprintf(mensaje, sizeof(mensaje), "%s#%s#%s", operario, tipo, texto);
    publicar(rk, TOPIC_NOTIFICACIONES, operario, mensaje);

    /* Situación del operario para API_Central / Front */
    if (strcmp(tipo, "OK") == 0) estado = "REGANDO";
    else if (strcmp(tipo, "DENEGADO") == 0 || strcmp(tipo, "RESUMEN") == 0) estado = "LIBRE";
    actualizar("UPDATE OPERARIOS SET ESTADO = IFNULL(%Q, ESTADO), MENSAJE = %Q, ULTIMA_ACT = %ld WHERE ID = %Q;",
               estado, texto, (long)time(NULL), operario);

    if (strcmp(tipo, "DENEGADO") == 0)
    {
        char ip[64] = "";
        campo_de("OPERARIOS", operario, "IP", ip, sizeof(ip));
        auditar(operario, ip, "RIEGO_DENEGADO", "%s", texto);
    }
}

/* Apunta (o actualiza) al operario con la IP que declara en su petición */
void registrar_operario(const char *operario, const char *ip, const char *estado)
{
    actualizar("INSERT OR IGNORE INTO OPERARIOS(ID) VALUES(%Q);", operario);
    actualizar("UPDATE OPERARIOS SET IP = %Q, ESTADO = %Q, ULTIMA_ACT = %ld WHERE ID = %Q;",
               ip, estado, (long)time(NULL), operario);
}

/* Publica la avería en el topic alertas_agua (para cualquier consumidor interesado) */
void publicar_alerta_kafka(const char *ws, const char *motivo)
{
    char payload[300];
    snprintf(payload, sizeof(payload), "{\"id_estacion\": \"%s\", \"estado\": \"KO\", \"alerta\": \"%.200s\"}", ws, motivo);
    if (publicar(NULL, TOPIC_ALERTAS, ws, payload) == 0)
        printf(AZUL "[KAFKA] Publicado en alertas_agua: %s" NORMAL "\n", payload);
}

/* ======================= COMUNICACIÓN CIFRADA CON LAS WS ======================= */

/* Llega un mensaje de 'ws' que no se puede descifrar con su clave: se marca el error (una sola vez) */
void comunicacion_no_comprensible(const char *ws, const char *ip, const char *canal)
{
    char texto[200];
    if (actualizar("UPDATE ESTACIONES SET ERROR_CLAVE = 1 WHERE ID = %Q AND ERROR_CLAVE = 0 AND CLAVE_SESION <> '';", ws) == 1)
    {
        snprintf(texto, sizeof(texto), "Imposible conectar con WS %s. Mensajes no comprensibles (%s).", ws, canal);
        printf(ROJO "[CIFRADO] %s" NORMAL "\n", texto);
        auditar(ws, ip, "ERROR_CIFRADO", "%s", texto);
    }
}

/* Mensaje de 'ws' descifrado correctamente: si estaba en error, se da por recuperada */
void comunicacion_correcta(const char *ws, const char *ip)
{
    char texto[160];
    if (actualizar("UPDATE ESTACIONES SET ERROR_CLAVE = 0 WHERE ID = %Q AND ERROR_CLAVE = 1;", ws) == 1)
    {
        snprintf(texto, sizeof(texto), "Comunicacion cifrada con WS %s restablecida.", ws);
        printf(VERDE "[CIFRADO] %s" NORMAL "\n", texto);
        auditar(ws, ip, "COMUNICACION_RESTABLECIDA", "%s", texto);
    }
}

/* ======================= PETICIONES Y EVENTOS DE RIEGO ======================= */

const char *texto_motivo(const char *motivo)
{
    if (strcmp(motivo, "TIEMPO") == 0) return "tiempo programado cumplido";
    if (strcmp(motivo, "MANUAL") == 0) return "finalizado manualmente en la estacion";
    if (strcmp(motivo, "FUGA") == 0) return "interrumpido por una fuga";
    if (strcmp(motivo, "ORDEN_CENTRAL") == 0) return "orden de CENTRAL";
    return motivo;
}

void listar_disponibles(rd_kafka_t *prod, const char *operario);

/* Petición de riego (de un operario, de la propia estación o del menú de CENTRAL) */
void tratar_peticion(rd_kafka_t *prod, const char *operario, const char *ws, const char *segundos)
{
    char texto[300], estado[32] = "", operario_actual[50] = "", error_clave[8] = "0";
    int duracion = atoi(segundos);
    if (duracion <= 0) duracion = DURACION_POR_DEFECTO;

    printf(CIAN "[PETICIÓN] %s solicita riego en %s durante %d s" NORMAL "\n", operario, ws, duracion);
    snprintf(texto, sizeof(texto), "Petición recibida: riego en %s durante %d s. Validando estación...", ws, duracion);
    notificar_fo(prod, operario, "INFO", texto);

    /* 1. La estación existe */
    if (!obtener_estacion(ws, estado, sizeof(estado), operario_actual, sizeof(operario_actual)))
    {
        snprintf(texto, sizeof(texto), "La estación %s no existe", ws);
        printf(ROJO " -> DENEGADO: %s" NORMAL "\n", texto);
        notificar_fo(prod, operario, "DENEGADO", texto);
        return;
    }

    /* 2. La comunicación cifrada con ella funciona */
    campo_estacion(ws, "ERROR_CLAVE", error_clave, sizeof(error_clave));
    if (atoi(error_clave) == 1)
    {
        snprintf(texto, sizeof(texto), "Imposible conectar con WS %s. Mensajes no comprensibles", ws);
        printf(ROJO " -> DENEGADO: %s" NORMAL "\n", texto);
        notificar_fo(prod, operario, "DENEGADO", texto);
        return;
    }

    /* 3. Está disponible */
    if (strcmp(estado, "AVAILABLE") != 0)
    {
        if (strcmp(estado, "WATERING") == 0)
            snprintf(texto, sizeof(texto), "La estación %s ya está regando (operario %s)", ws, operario_actual);
        else if (strcmp(estado, "KO") == 0)
            snprintf(texto, sizeof(texto), "La estación %s tiene una avería y no puede regar", ws);
        else if (strcmp(estado, "OUT_OF_SERVICE") == 0)
            snprintf(texto, sizeof(texto), "WS %s no disponible. WS fuera de servicio", ws);
        else
            snprintf(texto, sizeof(texto), "WS %s no disponible. Estación desconectada", ws);
        printf(ROJO " -> DENEGADO: %s" NORMAL "\n", texto);
        notificar_fo(prod, operario, "DENEGADO", texto);
        return;
    }

    /* 4. Reserva atómica: la condición ESTADO = 'AVAILABLE' dentro del UPDATE garantiza que, si dos
     *    peticiones llegan a la vez, solo una cambia la fila (la otra obtiene 0 filas cambiadas). */
    int cambios = actualizar(
        "UPDATE ESTACIONES SET ESTADO = 'WATERING', OPERARIO = %Q, CAUDAL = 0, VOLUMEN = 0, ULTIMA_ACT = %ld "
        "WHERE ID = %Q AND ESTADO = 'AVAILABLE' AND BLOQUEADA = 0 AND ALERTA_CLIMA = 0 AND ERROR_CLAVE = 0;",
        operario, (long)time(NULL), ws);
    if (cambios != 1)
    {
        snprintf(texto, sizeof(texto), "La estación %s acaba de ser ocupada por otro operario", ws);
        printf(ROJO " -> DENEGADO: %s" NORMAL "\n", texto);
        notificar_fo(prod, operario, "DENEGADO", texto);
        return;
    }

    /* 5. Autorizada: se pide a la estación que abra la electroválvula */
    snprintf(texto, sizeof(texto), "Estación %s disponible. Solicitando autorización a la estación...", ws);
    printf(VERDE " -> Estación disponible. Se envía la orden de apertura a %s" NORMAL "\n", ws);
    notificar_fo(prod, operario, "INFO", texto);

    char orden[128];
    snprintf(orden, sizeof(orden), "ABRIR#%s#%s#%d", ws, operario, duracion);
    enviar_a_ws(prod, ws, orden);

    snprintf(texto, sizeof(texto), "Riego en %s autorizado para %s (%d s)", ws, operario, duracion);
    auditar_ws(ws, "CAMBIO_ESTADO", texto);
}

/* Evento de una estación (ya descifrado): INICIO, RIEGO o FIN */
void tratar_evento(rd_kafka_t *prod, char *campos[], int n)
{
    char texto[400];

    if (strcmp(campos[0], "INICIO") == 0 && n >= 3)
    {
        printf(VERDE "[%s] Riego iniciado: electroválvula ABIERTA (operario %s)" NORMAL "\n", campos[1], campos[2]);
        snprintf(texto, sizeof(texto), "La estación %s ha autorizado el riego. Electroválvula ABIERTA.", campos[1]);
        notificar_fo(prod, campos[2], "OK", texto);
        auditar_ws(campos[1], "RIEGO_INICIADO", texto);
    }
    else if (strcmp(campos[0], "RIEGO") == 0 && n >= 5)
    {
        /* Telemetría de cada segundo: solo se acepta si la estación sigue regando */
        if (actualizar("UPDATE ESTACIONES SET CAUDAL = %f, VOLUMEN = %f, ULTIMA_ACT = %ld WHERE ID = %Q AND ESTADO = 'WATERING';",
                       atof(campos[3]), atof(campos[4]), (long)time(NULL), campos[1]) == 1)
        {
            char telemetria[256];
            printf("[%s] REGANDO  caudal %s L/min  volumen %s L  (operario %s)\n", campos[1], campos[3], campos[4], campos[2]);
            /* El operario no tiene la clave de la WS: CENTRAL le reenvía la telemetría por su canal */
            snprintf(telemetria, sizeof(telemetria), "%s#RIEGO#%s#%s#%s", campos[2], campos[1], campos[3], campos[4]);
            publicar(prod, TOPIC_NOTIFICACIONES, campos[2], telemetria);
        }
    }
    else if (strcmp(campos[0], "FIN") == 0 && n >= 6)
    {
        /* Solo vuelve a reposo si estaba regando: si entre medias pasó a KO (fuga), se queda en KO */
        actualizar("UPDATE ESTACIONES SET ESTADO = " SQL_REPOSO ", CAUDAL = 0, OPERARIO = '' WHERE ID = %Q AND ESTADO = 'WATERING';",
                   campos[1]);

        if (strncmp(campos[5], "RECHAZADO", 9) == 0)
        {
            snprintf(texto, sizeof(texto), "La estación %s ha rechazado el riego (%s)", campos[1], campos[5]);
            printf(ROJO "[%s] Riego rechazado por la estación: %s" NORMAL "\n", campos[1], campos[5]);
            notificar_fo(prod, campos[2], "DENEGADO", texto);
        }
        else
        {
            snprintf(texto, sizeof(texto), "Riego en %s terminado. Volumen total %s L, duración %s s, fin por: %s",
                     campos[1], campos[3], campos[4], texto_motivo(campos[5]));
            printf(AZUL "[%s] Riego finalizado. %s" NORMAL "\n", campos[1], texto);
            notificar_fo(prod, campos[2], "RESUMEN", texto);
            auditar_ws(campos[1], strcmp(campos[5], "FUGA") == 0 ? "INCIDENCIA_FUGA" : "RIEGO_FINALIZADO", texto);
        }
    }
}

/* Mensaje del topic peticiones_riego (operarios, en claro: el enunciado no les exige cifrado) */
void tratar_mensaje_fo(rd_kafka_t *prod, const char *payload, size_t len)
{
    char buffer[512], texto[200];
    char *campos[8];

    if (len >= sizeof(buffer)) len = sizeof(buffer) - 1;
    memcpy(buffer, payload, len);
    buffer[len] = '\0';
    int n = dividir_campos(buffer, campos, 8);

    if (strcmp(campos[0], "PETICION") == 0 && n >= 4)
    {
        /* LOCAL y CENTRAL son nombres internos: no se admiten por este canal sin cifrar */
        if (strcmp(campos[1], "LOCAL") == 0 || strcmp(campos[1], "CENTRAL") == 0) return;
        const char *ip = (n >= 5) ? campos[4] : "";
        registrar_operario(campos[1], ip, "ESPERANDO");
        snprintf(texto, sizeof(texto), "Pide riego en %.40s durante %.10s s", campos[2], campos[3]);
        auditar(campos[1], ip, "PETICION_RIEGO", "%s", texto);
        tratar_peticion(prod, campos[1], campos[2], campos[3]);
    }
    else if (strcmp(campos[0], "LISTAR") == 0 && n >= 2)
    {
        registrar_operario(campos[1], (n >= 3) ? campos[2] : "", "LIBRE");
        listar_disponibles(prod, campos[1]);
    }
}

/* Mensaje del topic eventos_ws (de una estación, CIFRADO). La clave de Kafka (ID, en claro)
 * indica con qué clave de sesión hay que descifrarlo. */
void tratar_mensaje_ws(rd_kafka_t *prod, const char *ws, const char *payload, size_t len)
{
    char cifrado[WM_MAX_CIFRADO], claro[WM_MAX_CLARO + 1], clave[WM_TAM_HEX], aad[80], ip[64] = "";
    char *campos[8];

    if (len >= sizeof(cifrado)) return;
    memcpy(cifrado, payload, len);
    cifrado[len] = '\0';

    campo_estacion(ws, "CLAVE_SESION", clave, sizeof(clave));
    campo_estacion(ws, "IP", ip, sizeof(ip));
    snprintf(aad, sizeof(aad), "EVENTO|%s", ws);
    if (wm_descifrar(clave, aad, cifrado, claro, sizeof(claro)) != 0)
    {
        if (clave[0]) comunicacion_no_comprensible(ws, ip, "evento por Kafka");
        else printf(AMARILLO "[CIFRADO] Evento de %s ignorado: la estación no tiene clave (revocada o sin autenticar)" NORMAL "\n", ws);
        return;
    }
    comunicacion_correcta(ws, ip);

    int n = dividir_campos(claro, campos, 8);

    /* Riego manual pedido desde la propia estación */
    if (strcmp(campos[0], "PETICION") == 0 && n >= 4)
    {
        if (strcmp(campos[1], "LOCAL") == 0 && strcmp(campos[2], ws) == 0)
            tratar_peticion(prod, campos[1], campos[2], campos[3]);
        return;
    }

    /* Con SU clave una estación solo puede hablar de sí misma */
    if (n < 2 || strcmp(campos[1], ws) != 0)
    {
        auditar_ws(ws, "MENSAJE_RECHAZADO", "La estacion habla en nombre de otra");
        return;
    }
    tratar_evento(prod, campos, n);
}

/* ======================= ADMINISTRACIÓN Y LISTADOS ======================= */

/* Lee las estaciones (todas o solo las del estado 'filtro'). Devuelve cuántas hay. */
int leer_estaciones(char ids[][50], char estados[][32], int max, const char *filtro)
{
    sqlite3 *db;
    sqlite3_stmt *st;
    int n = 0;

    if (sqlite3_open("central.db", &db) != SQLITE_OK) { sqlite3_close(db); return 0; }
    sqlite3_busy_timeout(db, 2000);
    if (sqlite3_prepare_v2(db, "SELECT ID, ESTADO FROM ESTACIONES ORDER BY ID;", -1, &st, NULL) == SQLITE_OK)
    {
        while (sqlite3_step(st) == SQLITE_ROW && n < max)
        {
            const char *estado = (const char *)sqlite3_column_text(st, 1);
            if (filtro && strcmp(estado, filtro) != 0) continue;
            snprintf(ids[n], 50, "%s", (const char *)sqlite3_column_text(st, 0));
            snprintf(estados[n], 32, "%s", estado);
            n++;
        }
        sqlite3_finalize(st);
    }
    sqlite3_close(db);
    return n;
}

/* Envía al operario la lista de estaciones disponibles */
void listar_disponibles(rd_kafka_t *prod, const char *operario)
{
    static char ids[MAX_ESTACIONES][50], estados[MAX_ESTACIONES][32];
    char texto[1024];
    int i, n = leer_estaciones(ids, estados, MAX_ESTACIONES, "AVAILABLE");

    if (n == 0)
        snprintf(texto, sizeof(texto), "No hay estaciones disponibles ahora mismo");
    else
    {
        snprintf(texto, sizeof(texto), "Estaciones disponibles (%d):", n);
        for (i = 0; i < n && strlen(texto) < sizeof(texto) - 80; i++)
        {
            strncat(texto, " ", sizeof(texto) - strlen(texto) - 1);
            strncat(texto, ids[i], sizeof(texto) - strlen(texto) - 1);
        }
    }
    printf("[LISTAR] %s pide las estaciones disponibles -> %s\n", operario, texto);
    notificar_fo(prod, operario, "INFO", texto);
}

/* Bloquea una estación: corta el riego si lo hay y la deja Fuera de Servicio */
void bloquear_ws(rd_kafka_t *prod, const char *id)
{
    char estado[32] = "", operario[50] = "";

    if (!obtener_estacion(id, estado, sizeof(estado), operario, sizeof(operario)))
    {
        printf(ROJO "[ADMIN] La estación %s no existe" NORMAL "\n", id);
        return;
    }
    if (strcmp(estado, "WATERING") == 0)
    {
        char orden[128], aviso[200];
        snprintf(orden, sizeof(orden), "CERRAR#%s#%s", id, operario);
        enviar_a_ws(prod, id, orden);
        snprintf(aviso, sizeof(aviso), "CENTRAL ha bloqueado %s: riego interrumpido. Estación Fuera de Servicio", id);
        notificar_fo(prod, operario, "INFO", aviso);
    }
    actualizar("UPDATE ESTACIONES SET BLOQUEADA = 1, ESTADO = 'OUT_OF_SERVICE', CAUDAL = 0, OPERARIO = '' WHERE ID = %Q;", id);
    auditar_ws(id, "BLOQUEO", "Estacion bloqueada desde el menu de CENTRAL");
    printf(AMARILLO "[ADMIN] %s bloqueada: FUERA DE SERVICIO" NORMAL "\n", id);
}

/* Quita el bloqueo. Solo vuelve a AVAILABLE si no queda otro motivo (clima o falta de clave). */
void activar_ws(const char *id)
{
    char estado[32] = "", operario[50] = "";

    if (!obtener_estacion(id, estado, sizeof(estado), operario, sizeof(operario)))
    {
        printf(ROJO "[ADMIN] La estación %s no existe" NORMAL "\n", id);
        return;
    }
    if (actualizar("UPDATE ESTACIONES SET BLOQUEADA = 0 WHERE ID = %Q AND BLOQUEADA = 1;", id) != 1)
    {
        printf("[ADMIN] %s no estaba bloqueada (estado actual: %s). No se cambia nada.\n", id, estado);
        return;
    }
    actualizar("UPDATE ESTACIONES SET ESTADO = " SQL_REPOSO " WHERE ID = %Q AND ESTADO = 'OUT_OF_SERVICE';", id);
    campo_estacion(id, "ESTADO", estado, sizeof(estado));
    auditar_ws(id, "DESBLOQUEO", estado);
    printf(VERDE "[ADMIN] %s desbloqueada. Estado: %s" NORMAL "\n", id, estado);
}

/* "Restaurar claves": borra la clave de sesión de UNA estación. Queda fuera de servicio hasta que
 * su Monitor se autentique otra vez (con un token nuevo del Registry). */
void revocar_clave(rd_kafka_t *prod, const char *id)
{
    char estado[32] = "", operario[50] = "", aviso[200];

    if (!obtener_estacion(id, estado, sizeof(estado), operario, sizeof(operario)))
    {
        printf(ROJO "[ADMIN] La estación %s no existe" NORMAL "\n", id);
        return;
    }
    if (strcmp(estado, "WATERING") == 0)
    {
        char orden[128];
        /* La orden de cierre se envía ANTES de borrar la clave (después ya no se podría cifrar) */
        snprintf(orden, sizeof(orden), "CERRAR#%s#%s", id, operario);
        enviar_a_ws(prod, id, orden);
        snprintf(aviso, sizeof(aviso), "Riego en %s interrumpido: CENTRAL ha revocado la clave de la estacion", id);
        notificar_fo(prod, operario, "RESUMEN", aviso);
    }
    actualizar("UPDATE ESTACIONES SET CLAVE_SESION = '', CLAVE_RESPALDO = '', ERROR_CLAVE = 0, ESTADO = 'OUT_OF_SERVICE', "
               "CAUDAL = 0, OPERARIO = '' WHERE ID = %Q;", id);
    auditar_ws(id, "CLAVE_REVOCADA", "Clave borrada desde CENTRAL; requiere nueva autenticacion");
    printf(AMARILLO "[ADMIN] Clave de %s revocada: FUERA DE SERVICIO hasta que se autentique de nuevo" NORMAL "\n", id);
}

/* PRUEBA: cambia la clave de sesión SOLO en CENTRAL (guarda la buena para poder restaurarla) */
void simular_clave_erronea(const char *id)
{
    char falsa[WM_TAM_HEX];
    wm_generar_clave_hex(falsa);
    if (actualizar("UPDATE ESTACIONES SET CLAVE_RESPALDO = CLAVE_SESION, CLAVE_SESION = %Q "
                   "WHERE ID = %Q AND CLAVE_SESION <> '' AND CLAVE_RESPALDO = '';", falsa, id) == 1)
    {
        auditar_ws(id, "PRUEBA_CLAVE", "Clave cambiada solo en CENTRAL (simulacion de error)");
        printf(AMARILLO "[ADMIN] Clave de %s cambiada SOLO en CENTRAL. Usa 'clave_ok %s' para restaurarla." NORMAL "\n", id, id);
    }
    else
        printf("[ADMIN] %s no existe, no tiene clave o ya tiene una clave cambiada.\n", id);
}

/* PRUEBA: restaura la clave buena guardada por simular_clave_erronea */
void restaurar_clave_simulada(const char *id)
{
    if (actualizar("UPDATE ESTACIONES SET CLAVE_SESION = CLAVE_RESPALDO, CLAVE_RESPALDO = '' "
                   "WHERE ID = %Q AND CLAVE_RESPALDO <> '';", id) == 1)
    {
        auditar_ws(id, "PRUEBA_CLAVE", "Clave original restaurada en CENTRAL");
        printf(VERDE "[ADMIN] Clave de %s restaurada. La comunicación se recuperará con el próximo mensaje." NORMAL "\n", id);
    }
    else
        printf("[ADMIN] %s no tiene ninguna clave cambiada que restaurar.\n", id);
}

/* Informe de WM_W sobre una estación: datos = "WS|alerta(0/1)|temperatura|ciudad|descripcion" */
int aplicar_clima(const char *datos, const char *ip_origen)
{
    char copia[256], ws[50] = "", ciudad[80] = "", descripcion[80] = "", temp[20] = "", alerta_txt[4] = "";
    char anterior[8], motivo[256];
    char *resto = copia, *trozo;
    char *destinos[5] = {ws, alerta_txt, temp, ciudad, descripcion};
    int tams[5] = {sizeof(ws), sizeof(alerta_txt), sizeof(temp), sizeof(ciudad), sizeof(descripcion)};
    int i;

    snprintf(copia, sizeof(copia), "%s", datos);
    for (i = 0; i < 5 && (trozo = strsep(&resto, "|")) != NULL; i++)
        snprintf(destinos[i], tams[i], "%s", trozo);

    if (i < 2 || !campo_estacion(ws, "ALERTA_CLIMA", anterior, sizeof(anterior))) return -1;
    int alerta = (alerta_txt[0] == '1');

    /* El clima se guarda siempre para mostrarlo en el Front */
    actualizar("UPDATE ESTACIONES SET CIUDAD = %Q, TEMPERATURA = %Q, CLIMA = %Q WHERE ID = %Q;", ciudad, temp, descripcion, ws);

    if (alerta == atoi(anterior)) return 0; /* sin cambios: no se repite la orden cada 4 s */

    actualizar("UPDATE ESTACIONES SET ALERTA_CLIMA = %d WHERE ID = %Q;", alerta, ws);
    snprintf(motivo, sizeof(motivo), "%s en %s: %s %s C", alerta ? "Alerta" : "Fin de alerta", ciudad, descripcion, temp);

    rd_kafka_t *prod = kafka_crear_productor(broker_ip, broker_puerto);
    if (alerta)
    {
        /* Si está regando no se toca: el riego acaba con normalidad y al llegar el FIN, SQL_REPOSO
         * la deja fuera de servicio */
        actualizar("UPDATE ESTACIONES SET ESTADO = 'OUT_OF_SERVICE' WHERE ID = %Q AND ESTADO = 'AVAILABLE';", ws);
        enviar_a_ws(prod, ws, "PARADA_CLIMA");
    }
    else
    {
        actualizar("UPDATE ESTACIONES SET ESTADO = " SQL_REPOSO " WHERE ID = %Q AND ESTADO = 'OUT_OF_SERVICE';", ws);
        enviar_a_ws(prod, ws, "RESTAURAR");
    }
    if (prod) { rd_kafka_flush(prod, 2000); rd_kafka_destroy(prod); }

    auditar("WM_W", ip_origen, alerta ? "ALERTA_CLIMA" : "FIN_ALERTA_CLIMA", "%s: %s", ws, motivo);
    printf(AMARILLO "[CLIMA] %s -> %s" NORMAL "\n", ws, motivo);
    return 0;
}

/* Estado de WM_W / OpenWeather: datos = "OK|texto" o "KO|texto". Se audita solo cuando cambia. */
void aplicar_meteo(const char *datos, const char *ip_origen)
{
    char anterior[300] = "", estado[300];

    snprintf(estado, sizeof(estado), "%s", datos);
    consultar_texto("SELECT VALOR FROM SISTEMA WHERE CLAVE = 'METEO';", anterior, sizeof(anterior));
    sistema_poner("METEO", estado); /* la hora sirve también de señal de vida de WM_W */

    if (strncmp(anterior, estado, 2) == 0) return; /* mismo OK/KO que antes */
    if (strncmp(estado, "KO", 2) == 0)
    {
        printf(ROJO "[CLIMA] %s" NORMAL "\n", estado + 3);
        auditar("WM_W", ip_origen, "ERROR_CLIMA", "%s", estado + 3);
    }
    else
    {
        printf(VERDE "[CLIMA] Conexión con OpenWeather disponible" NORMAL "\n");
        auditar("WM_W", ip_origen, "CLIMA_RESTABLECIDO", "Conexion con OpenWeather disponible");
    }
}

/* Menú de teclado de CENTRAL (proceso hijo) */
void bucle_admin()
{
    static char ids[MAX_ESTACIONES][50], estados[MAX_ESTACIONES][32];
    char linea[200], orden[50], destino[50];
    rd_kafka_t *prod = kafka_crear_productor(broker_ip, broker_puerto);

    signal(SIGINT, SIG_DFL);
    signal(SIGTERM, SIG_DFL);

    printf(CIAN "[ADMIN] Menú de CENTRAL: iniciar <WS|todas> [seg] | bloquear <WS|todas> | activar <WS|todas> | "
                "revocar <WS> | clave_mal <WS> | clave_ok <WS> | estado | ayuda" NORMAL "\n");

    while (fgets(linea, sizeof(linea), stdin) != NULL)
    {
        int seg = 0, i, n;
        orden[0] = destino[0] = '\0';
        if (sscanf(linea, "%49s %49s %d", orden, destino, &seg) < 1) continue;

        if (strcmp(orden, "estado") == 0)
        {
            n = leer_estaciones(ids, estados, MAX_ESTACIONES, NULL);
            for (i = 0; i < n; i++)
            {
                char err[8] = "0";
                campo_estacion(ids[i], "ERROR_CLAVE", err, sizeof(err));
                printf("  %-10s %-15s%s\n", ids[i], estados[i], atoi(err) ? "  [MENSAJES NO COMPRENSIBLES]" : "");
            }
            if (n == 0) printf("  (no hay estaciones registradas)\n");
        }
        else if (strcmp(orden, "ayuda") == 0)
        {
            printf("  iniciar <WS-01|todas> [segundos]   inicia un riego como si lo pidiera un operario\n");
            printf("  bloquear <WS-01|todas>             corta el riego y pone la estación Fuera de Servicio\n");
            printf("  activar <WS-01|todas>              quita el bloqueo de las estaciones\n");
            printf("  revocar <WS-01>                    RESTAURAR CLAVES: borra la clave y obliga a autenticarse de nuevo\n");
            printf("  clave_mal <WS-01>                  PRUEBA: cambia la clave solo en CENTRAL (error de comunicación)\n");
            printf("  clave_ok <WS-01>                   PRUEBA: vuelve a poner la clave correcta\n");
            printf("  estado                             lista todas las estaciones con su estado\n");
        }
        else if (strcmp(orden, "revocar") == 0 && destino[0])
        {
            revocar_clave(prod, destino);
            rd_kafka_flush(prod, 2000);
        }
        else if (strcmp(orden, "clave_mal") == 0 && destino[0])
            simular_clave_erronea(destino);
        else if (strcmp(orden, "clave_ok") == 0 && destino[0])
            restaurar_clave_simulada(destino);
        else if ((strcmp(orden, "iniciar") == 0 || strcmp(orden, "bloquear") == 0 || strcmp(orden, "activar") == 0) && destino[0])
        {
            /* "todas" aplica la orden a todas las estaciones registradas */
            if (strcmp(destino, "todas") == 0) n = leer_estaciones(ids, estados, MAX_ESTACIONES, NULL);
            else { snprintf(ids[0], 50, "%s", destino); n = 1; }

            for (i = 0; i < n; i++)
            {
                if (strcmp(orden, "iniciar") == 0)
                {
                    char segundos[16];
                    snprintf(segundos, sizeof(segundos), "%d", seg);
                    printf(CIAN "[ADMIN] CENTRAL ordena iniciar riego en %s" NORMAL "\n", ids[i]);
                    tratar_peticion(prod, "CENTRAL", ids[i], segundos);
                }
                else if (strcmp(orden, "bloquear") == 0)
                    bloquear_ws(prod, ids[i]);
                else
                    activar_ws(ids[i]);
            }
            rd_kafka_poll(prod, 200);
            rd_kafka_flush(prod, 2000);
        }
        else
            printf("  Orden no reconocida. Escribe 'ayuda'.\n");
    }
    exit(0);
}

/* ======================= VIGILANCIA (cada 5 s, en el proceso de Kafka) ======================= */

void vigilar_estaciones(rd_kafka_t *prod)
{
    static char ids[MAX_ESTACIONES][50], estados[MAX_ESTACIONES][32];
    int i, n = leer_estaciones(ids, estados, MAX_ESTACIONES, NULL);
    long ahora = (long)time(NULL);

    for (i = 0; i < n; i++)
    {
        /* 1. Regando sin telemetría desde hace 15 s: se cancela y se avisa al operario */
        if (strcmp(estados[i], "WATERING") == 0)
        {
            char estado[32], operario[50] = "", texto[200];
            obtener_estacion(ids[i], estado, sizeof(estado), operario, sizeof(operario));
            if (actualizar("UPDATE ESTACIONES SET ESTADO = " SQL_REPOSO ", CAUDAL = 0, OPERARIO = '' "
                           "WHERE ID = %Q AND ESTADO = 'WATERING' AND ULTIMA_ACT < %ld;",
                           ids[i], ahora - SEGUNDOS_SIN_TELEMETRIA) == 1)
            {
                snprintf(texto, sizeof(texto), "WS %s no disponible: sin datos de riego en %d s. Riego cancelado.",
                         ids[i], SEGUNDOS_SIN_TELEMETRIA);
                printf(AMARILLO "[VIGILANTE] %s" NORMAL "\n", texto);
                auditar_ws(ids[i], "ERROR", texto);
                if (operario[0]) notificar_fo(prod, operario, "RESUMEN", texto);
            }
        }
        /* 2. Monitor sin señales de vida: DISCONNECTED */
        if (actualizar("UPDATE ESTACIONES SET ESTADO = 'DISCONNECTED', CAUDAL = 0, OPERARIO = '' "
                       "WHERE ID = %Q AND ESTADO NOT IN ('DISCONNECTED', 'OUT_OF_SERVICE', 'WATERING') AND ULTIMO_LATIDO < %ld;",
                       ids[i], ahora - SEGUNDOS_SIN_LATIDO) == 1)
        {
            printf(AMARILLO "[VIGILANTE] Imposible conectar con WS %s: el Monitor no da señales. DESCONECTADA." NORMAL "\n", ids[i]);
            auditar_ws(ids[i], "CAMBIO_ESTADO", "DISCONNECTED: el Monitor no da senales de vida");
        }
    }
}

/* Comprueba si el broker responde y lo anota en SISTEMA (lo muestra el Front). Avisa al cambiar. */
void vigilar_kafka(rd_kafka_t *prod, int *anterior)
{
    int vivo = kafka_broker_vivo(prod, 1500);
    sistema_poner("KAFKA", vivo ? "OK" : "CAIDO");
    if (vivo == *anterior) return;
    *anterior = vivo;
    if (vivo)
    {
        printf(VERDE "[KAFKA] Conexión con el broker %s:%s disponible" NORMAL "\n", broker_ip, broker_puerto);
        auditar("CENTRAL", broker_ip, "KAFKA_RESTABLECIDO", "Broker %s:%s disponible", broker_ip, broker_puerto);
    }
    else
    {
        printf(ROJO "[KAFKA] Imposible conectar con Kafka (%s:%s). Se sigue reintentando..." NORMAL "\n", broker_ip, broker_puerto);
        auditar("CENTRAL", broker_ip, "ERROR_KAFKA", "Imposible conectar con Kafka %s:%s", broker_ip, broker_puerto);
    }
}

/* ======================= PROCESO CONSUMIDOR DE KAFKA ======================= */

void bucle_kafka()
{
    const char *topics[] = {TOPIC_PETICIONES, TOPIC_EVENTOS};
    time_t ultima_vigilancia = 0;
    int kafka_vivo = -1;

    signal(SIGINT, SIG_DFL);
    signal(SIGTERM, SIG_DFL);

    rd_kafka_t *prod = kafka_crear_productor(broker_ip, broker_puerto);
    rd_kafka_t *cons = kafka_crear_consumidor(broker_ip, broker_puerto, "wm_central", topics, 2);
    if (!prod || !cons)
    {
        fprintf(stderr, ROJO "[KAFKA] No se pudo iniciar el consumidor de CENTRAL" NORMAL "\n");
        exit(1); /* el proceso padre lo volverá a lanzar */
    }
    printf(VERDE "[KAFKA] CENTRAL escuchando peticiones y eventos de riego en %s:%s" NORMAL "\n", broker_ip, broker_puerto);

    while (1)
    {
        rd_kafka_message_t *m = rd_kafka_consumer_poll(cons, 500);
        if (m)
        {
            if (!m->err)
            {
                if (strcmp(rd_kafka_topic_name(m->rkt), TOPIC_EVENTOS) == 0)
                {
                    char ws[50];
                    snprintf(ws, sizeof(ws), "%.*s", (int)m->key_len, m->key ? (const char *)m->key : "");
                    tratar_mensaje_ws(prod, ws, (const char *)m->payload, m->len);
                }
                else
                    tratar_mensaje_fo(prod, (const char *)m->payload, m->len);
            }
            rd_kafka_message_destroy(m);
        }
        rd_kafka_poll(prod, 0);

        if (time(NULL) - ultima_vigilancia >= 5)
        {
            ultima_vigilancia = time(NULL);
            vigilar_kafka(prod, &kafka_vivo);
            vigilar_estaciones(prod);
        }
    }
}

void lanzar_hijo_kafka()
{
    hijo_kafka = fork();
    if (hijo_kafka == 0)
    {
        close(s);
        bucle_kafka();
        exit(0);
    }
}

/* ======================= SERVIDOR DE SOCKETS ======================= */

/*
 * AUTENTICACIÓN con el TOKEN caducable que el Registry entregó al Monitor.
 * El Monitor cifra "AUTENTICAR" usando el token como clave: el token NUNCA viaja por la red.
 * Si se descifra bien, el token se consume (un solo uso) y se entrega una clave de sesión nueva,
 * única para esta WS, cifrada con ese mismo token.  Respuesta: OK#<clave cifrada> o ERROR#motivo
 */
void atender_autenticacion(const char *ws, const char *datos, const char *ip, char *respuesta, int tam)
{
    char token[WM_TAM_HEX], expira_txt[32], clave[WM_TAM_HEX], claro[64], aad[80], cifrado[WM_MAX_CIFRADO];

    if (!campo_de("CREDENCIALES", ws, "TOKEN", token, sizeof(token)))
    {
        printf(ROJO " -> AUTENTICACIÓN DENEGADA: %s no está dada de alta en el Registry" NORMAL "\n", ws);
        auditar(ws, ip, "AUTENTICACION_FALLIDA", "Estacion sin alta en el Registry");
        snprintf(respuesta, tam, "ERROR#NO_REGISTRADA");
        return;
    }
    if (!token[0])
    {
        printf(ROJO " -> AUTENTICACIÓN DENEGADA: %s no tiene token (debe pedirlo al Registry)" NORMAL "\n", ws);
        auditar(ws, ip, "AUTENTICACION_FALLIDA", "Sin token vigente del Registry");
        snprintf(respuesta, tam, "ERROR#SIN_TOKEN");
        return;
    }
    campo_de("CREDENCIALES", ws, "TOKEN_EXPIRA", expira_txt, sizeof(expira_txt));
    if (atol(expira_txt) < (long)time(NULL))
    {
        actualizar("UPDATE CREDENCIALES SET TOKEN = '' WHERE ID = %Q;", ws);
        printf(ROJO " -> AUTENTICACIÓN DENEGADA: el token de %s ha caducado" NORMAL "\n", ws);
        auditar(ws, ip, "AUTENTICACION_FALLIDA", "Token caducado");
        snprintf(respuesta, tam, "ERROR#TOKEN_CADUCADO");
        return;
    }
    snprintf(aad, sizeof(aad), "AUTH|%s", ws);
    if (wm_descifrar(token, aad, datos, claro, sizeof(claro)) != 0 || strcmp(claro, "AUTENTICAR") != 0)
    {
        printf(ROJO " -> AUTENTICACIÓN DENEGADA: credencial incorrecta de %s" NORMAL "\n", ws);
        auditar(ws, ip, "AUTENTICACION_FALLIDA", "Token incorrecto");
        snprintf(respuesta, tam, "ERROR#CREDENCIAL_INCORRECTA");
        return;
    }
    /* Consumo atómico: si dos conexiones usan el mismo token a la vez, solo una lo consigue */
    if (actualizar("UPDATE CREDENCIALES SET TOKEN = '' WHERE ID = %Q AND TOKEN = %Q;", ws, token) != 1)
    {
        snprintf(respuesta, tam, "ERROR#TOKEN_USADO");
        return;
    }

    snprintf(aad, sizeof(aad), "AUTHOK|%s", ws);
    if (wm_generar_clave_hex(clave) != 0 || wm_cifrar(token, aad, clave, cifrado, sizeof(cifrado)) != 0)
    {
        snprintf(respuesta, tam, "ERROR#INTERNO");
        return;
    }

    /* Primera vez: se crea la fila. Después se actualiza SIN borrar bloqueos ni alertas */
    actualizar("INSERT OR IGNORE INTO ESTACIONES (ID, UBICACION, ESTADO) VALUES (%Q, '', 'DISCONNECTED');", ws);
    if (actualizar("UPDATE ESTACIONES SET UBICACION = (SELECT UBICACION FROM CREDENCIALES WHERE ID = %Q), "
                   "IP = %Q, CLAVE_SESION = %Q, CLAVE_RESPALDO = '', ERROR_CLAVE = 0, ULTIMO_LATIDO = %ld WHERE ID = %Q;",
                   ws, ip, clave, (long)time(NULL), ws) != 1)
    {
        snprintf(respuesta, tam, "ERROR#INTERNO");
        return;
    }
    /* UPDATE aparte: SQL_REPOSO tiene que ver ya la clave nueva */
    actualizar("UPDATE ESTACIONES SET ESTADO = " SQL_REPOSO ", CAUDAL = 0, OPERARIO = '' WHERE ID = %Q AND ESTADO <> 'WATERING';", ws);

    printf(VERDE " -> %s autenticada desde %s. Clave de sesión entregada." NORMAL "\n", ws, ip);
    auditar(ws, ip, "AUTENTICACION_OK", "Token del Registry valido; clave de sesion nueva entregada");
    snprintf(respuesta, tam, "OK#%s", cifrado);
}

/* Avería de una estación (fuga o Engine caído). Si estaba regando se corta inmediatamente. */
void averia_estacion(const char *ws, const char *ip, const char *motivo)
{
    char estado_anterior[32] = "", operario[50] = "";

    obtener_estacion(ws, estado_anterior, sizeof(estado_anterior), operario, sizeof(operario));
    if (strcmp(estado_anterior, "KO") == 0) return; /* ya se sabía */
    if (actualizar("UPDATE ESTACIONES SET ESTADO = 'KO', CAUDAL = 0 WHERE ID = %Q AND ESTADO <> 'OUT_OF_SERVICE';", ws) != 1)
        return;

    printf(ROJO " -> [AVERÍA] %s: %s" NORMAL "\n", ws, motivo);
    auditar(ws, ip, "INCIDENCIA", "%s", motivo);
    if (strcmp(estado_anterior, "WATERING") == 0)
    {
        char orden[128], aviso[200];
        snprintf(orden, sizeof(orden), "CERRAR#%s#%s", ws, operario);
        enviar_a_ws(NULL, ws, orden);
        snprintf(aviso, sizeof(aviso), "Avería detectada en %s: riego interrumpido inmediatamente", ws);
        notificar_fo(NULL, operario, "INFO", aviso);
    }
    publicar_alerta_kafka(ws, motivo);
}

/* Mensaje del Monitor cifrado con su clave de sesión: ESTADO#OK|KO..., ALERTA#texto o RECUPERADA#texto */
void atender_mensaje_cifrado(const char *ws, const char *datos, const char *ip, char *respuesta, int tam)
{
    char clave[WM_TAM_HEX], claro[WM_MAX_CLARO + 1], aad[80], contestacion[200], cifrado[WM_MAX_CIFRADO];
    char *campos[2];

    if (!campo_estacion(ws, "CLAVE_SESION", clave, sizeof(clave)) || !clave[0])
    {
        auditar(ws, ip, "MENSAJE_RECHAZADO", "Estacion sin clave de sesion (no autenticada o revocada)");
        snprintf(respuesta, tam, "ERROR#REVOCADA");
        return;
    }
    snprintf(aad, sizeof(aad), "SOCK|%s", ws);
    if (wm_descifrar(clave, aad, datos, claro, sizeof(claro)) != 0 || dividir_campos(claro, campos, 2) != 2)
    {
        comunicacion_no_comprensible(ws, ip, "socket del Monitor");
        snprintf(respuesta, tam, "ERROR#NO_COMPRENSIBLE");
        return;
    }

    /* Mensaje auténtico: es una señal de vida (y puede traer una IP nueva) */
    comunicacion_correcta(ws, ip);
    actualizar("UPDATE ESTACIONES SET ULTIMO_LATIDO = %ld, IP = %Q WHERE ID = %Q;", (long)time(NULL), ip, ws);
    snprintf(contestacion, sizeof(contestacion), "STATUS#OK#Recibido");

    if (strcmp(campos[0], "ALERTA") == 0)
        averia_estacion(ws, ip, campos[1]);
    else if (strcmp(campos[0], "RECUPERADA") == 0)
    {
        if (actualizar("UPDATE ESTACIONES SET ESTADO = " SQL_REPOSO ", CAUDAL = 0, OPERARIO = '' "
                       "WHERE ID = %Q AND ESTADO IN ('KO', 'DISCONNECTED');", ws) == 1)
        {
            printf(VERDE " -> %s recuperada: %s" NORMAL "\n", ws, campos[1]);
            auditar(ws, ip, "RECUPERACION", "%s", campos[1]);
        }
    }
    else if (strcmp(campos[0], "ESTADO") == 0)
    {
        /* El Monitor informa cada 5 s del estado real de su estación. Así, aunque se pierda un
         * ALERTA o un RECUPERADA (CENTRAL caída en ese momento), el estado se corrige solo. */
        if (strcmp(campos[1], "OK") == 0)
        {
            if (actualizar("UPDATE ESTACIONES SET ESTADO = " SQL_REPOSO " WHERE ID = %Q AND ESTADO IN ('DISCONNECTED', 'KO');", ws) == 1)
            {
                printf(VERDE " -> %s operativa de nuevo" NORMAL "\n", ws);
                auditar(ws, ip, "CAMBIO_ESTADO", "La estacion vuelve a estar operativa");
            }
        }
        else
            averia_estacion(ws, ip, strncmp(campos[1], "KO - ", 5) == 0 ? campos[1] + 5 : "El Monitor informa KO");
    }
    else
        snprintf(contestacion, sizeof(contestacion), "STATUS#ERROR#Comando no reconocido");

    /* La respuesta también va cifrada */
    snprintf(aad, sizeof(aad), "SOCKR|%s", ws);
    if (wm_cifrar(clave, aad, contestacion, cifrado, sizeof(cifrado)) == 0)
        snprintf(respuesta, tam, "SEC#%s", cifrado);
    else
        snprintf(respuesta, tam, "ERROR#INTERNO");
}

/* Comprueba que una trama interna (CLIMA, METEO, PING) viene de API_Central: misma máquina y token */
int es_api_central(const char *ip, const char *token_recibido)
{
    const char *token = getenv("TOKEN_INTERNO");
    return strcmp(ip, "127.0.0.1") == 0 && token && token[0] && strcmp(token, token_recibido) == 0;
}

/* Atiende una conexión (se ejecuta en un proceso hijo) */
void atender_conexion(int s2, const char *ip_cliente, int numero)
{
    char mensaje[1024], comando[50], id_estacion[50], datos[WM_MAX_CIFRADO], respuesta[WM_MAX_CIFRADO + 16];
    int recibidos, n;

    recibidos = read(s2, mensaje, sizeof(mensaje) - 1);
    if (recibidos <= 0)
    {
        fprintf(stderr, "Error leyendo el mensaje\n");
        return;
    }
    mensaje[recibidos] = '\0';
    mensaje[strcspn(mensaje, "\r\n")] = '\0';

    /* Las tramas periódicas (SEC de los Monitores cada 5 s, CLIMA, METEO y PING) no se imprimen:
     * de ellas solo se muestra lo que cambia el estado del sistema */
    int interna = strncmp(mensaje, "CLIMA#", 6) == 0 || strncmp(mensaje, "METEO#", 6) == 0 || strncmp(mensaje, "PING#", 5) == 0;
    if (!interna && strncmp(mensaje, "SEC#", 4) != 0)
        printf("[Conexión #%d] Trama recibida (%.4s) desde %s\n", numero, mensaje, ip_cliente);

    if (sscanf(mensaje, "%49[^#]#%49[^#]#%899[^\n]", comando, id_estacion, datos) != 3)
        snprintf(respuesta, sizeof(respuesta), "ERROR#TRAMA_MAL_FORMADA");
    else if (strcmp(comando, "AUTH") == 0)
        atender_autenticacion(id_estacion, datos, ip_cliente, respuesta, sizeof(respuesta));
    else if (strcmp(comando, "SEC") == 0)
        atender_mensaje_cifrado(id_estacion, datos, ip_cliente, respuesta, sizeof(respuesta));
    else if (interna)
    {
        /* En estas tramas el segundo campo es el TOKEN_INTERNO */
        if (!es_api_central(ip_cliente, id_estacion))
        {
            auditar("DESCONOCIDO", ip_cliente, "ACCESO_DENEGADO", "Trama interna %s no autorizada", comando);
            snprintf(respuesta, sizeof(respuesta), "ERROR#NO_AUTORIZADO");
        }
        else if (strcmp(comando, "CLIMA") == 0)
            snprintf(respuesta, sizeof(respuesta), "%s",
                     aplicar_clima(datos, ip_cliente) == 0 ? "STATUS#OK" : "ERROR#ESTACION_DESCONOCIDA");
        else
        {
            if (strcmp(comando, "METEO") == 0) aplicar_meteo(datos, ip_cliente);
            snprintf(respuesta, sizeof(respuesta), "STATUS#OK");
        }
    }
    else
    {
        auditar(id_estacion, ip_cliente, "ACCESO_DENEGADO", "Comando no admitido: %s", comando);
        snprintf(respuesta, sizeof(respuesta), "ERROR#COMANDO_NO_ADMITIDO");
    }

    n = strlen(respuesta);
    if (write(s2, respuesta, n) < n)
        fprintf(stderr, "Error enviando la respuesta\n");
}

/* Ctrl+C o docker stop: se terminan los procesos hijo y se cierra el socket de escucha */
void finalizar(int senyal)
{
    (void)senyal;
    printf("Recibida la señal de fin\n");
    if (hijo_kafka > 0) kill(hijo_kafka, SIGTERM);
    if (hijo_admin > 0) kill(hijo_admin, SIGTERM);
    close(s);
    exit(0);
}

int main(int argc, char *argv[])
{
    struct sockaddr_in dir_servidor, dir_cliente;
    socklen_t long_dir_cliente;
    int s2, contador = 0;

    if (argc != 4)
    {
        fprintf(stderr, "Error. Faltan argumentos\n");
        fprintf(stderr, "Sintaxis: %s <Puerto> <IP_Broker> <Puerto_Broker>\n", argv[0]);
        fprintf(stderr, "Ejemplo : %s 8080 127.0.0.1 9092\n", argv[0]);
        return 1;
    }
    char *servidor_puerto = argv[1];
    broker_ip = argv[2];
    broker_puerto = argv[3];

    setvbuf(stdout, NULL, _IOLBF, 0); /* salida por líneas: evita logs duplicados al hacer fork() */
    inicializar_bd();

    /* Paso 1: socket de escucha */
    s = socket(AF_INET, SOCK_STREAM, 0);
    if (s == -1)
    {
        fprintf(stderr, "Error. No se puede abrir el socket\n");
        return 1;
    }
    int opcion = 1;
    setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &opcion, sizeof(opcion)); /* reiniciar sin esperar a TIME_WAIT */

    /* Paso 2: puerto de escucha */
    dir_servidor.sin_family = AF_INET;
    dir_servidor.sin_port = htons(atoi(servidor_puerto));
    dir_servidor.sin_addr.s_addr = INADDR_ANY;
    if (bind(s, (struct sockaddr *)&dir_servidor, sizeof(dir_servidor)) == -1)
    {
        fprintf(stderr, "Error. No se puede asociar el puerto %s\n", servidor_puerto);
        close(s);
        return 1;
    }

    /* Paso 3: escuchar. accept() se despierta cada 5 s para comprobar el proceso de Kafka */
    if (listen(s, 16) == -1)
    {
        fprintf(stderr, "Error preparando servidor\n");
        close(s);
        return 1;
    }
    struct timeval espera = {5, 0};
    setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &espera, sizeof(espera));

    signal(SIGINT, finalizar);
    signal(SIGTERM, finalizar);
    signal(SIGCHLD, SIG_IGN); /* los hijos terminados no quedan zombis */
    signal(SIGPIPE, SIG_IGN); /* si un cliente se va, write() devuelve error en vez de matar el proceso */

    /* Procesos hijo: Kafka y, si hay terminal, el menú */
    lanzar_hijo_kafka();
    if (isatty(STDIN_FILENO))
    {
        hijo_admin = fork();
        if (hijo_admin == 0)
        {
            close(s);
            bucle_admin();
            exit(0);
        }
    }

    printf("Esperando conexiones en el puerto %s...\n", servidor_puerto);

    /* Paso 4: atender conexiones, un proceso hijo por conexión */
    while (1)
    {
        /* Si el proceso de Kafka ha muerto, se vuelve a lanzar (resiliencia) */
        if (kill(hijo_kafka, 0) == -1 && errno == ESRCH)
        {
            printf(AMARILLO "[CENTRAL] El proceso de Kafka se ha detenido. Relanzándolo..." NORMAL "\n");
            lanzar_hijo_kafka();
        }

        long_dir_cliente = sizeof(dir_cliente);
        s2 = accept(s, (struct sockaddr *)&dir_cliente, &long_dir_cliente);
        if (s2 == -1)
        {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
            break;
        }
        contador++;

        pid_t proceso = fork();
        if (proceso == -1)
        {
            close(s2);
            continue;
        }
        if (proceso == 0)
        {
            char ip_cliente[INET_ADDRSTRLEN] = "";
            close(s);
            inet_ntop(AF_INET, &dir_cliente.sin_addr, ip_cliente, sizeof(ip_cliente));
            /* Un cliente que no envía nada no puede bloquear a este proceso para siempre */
            struct timeval tv = {5, 0};
            setsockopt(s2, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
            atender_conexion(s2, ip_cliente, contador);
            close(s2);
            exit(0);
        }
        close(s2);
    }

    close(s);
    if (hijo_kafka > 0) kill(hijo_kafka, SIGTERM);
    if (hijo_admin > 0) kill(hijo_admin, SIGTERM);
    return 0;
}
