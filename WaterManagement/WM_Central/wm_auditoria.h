/*
 * wm_auditoria.h - Registro de auditoría de CENTRAL.
 * Cada evento tiene: FECHA y hora | ACTOR (quién) | IP (desde dónde) | ACCION (qué) | DETALLE.
 * Se guarda dos veces: en la tabla AUDITORIA (la consulta API_Central) y en auditoria.log
 * (una línea por evento, se puede ver con 'tail -f').
 */
#ifndef WM_AUDITORIA_H
#define WM_AUDITORIA_H

#include <stdio.h>
#include <stdarg.h>
#include <time.h>
#include <sqlite3.h>

#define SQL_TABLA_AUDITORIA \
    "CREATE TABLE IF NOT EXISTS AUDITORIA(" \
    "N INTEGER PRIMARY KEY AUTOINCREMENT, FECHA TEXT NOT NULL, ACTOR TEXT NOT NULL," \
    "IP TEXT NOT NULL, ACCION TEXT NOT NULL, DETALLE TEXT NOT NULL);"

__attribute__((unused, format(printf, 4, 5)))
static void auditar(const char *actor, const char *ip, const char *accion, const char *formato, ...)
{
    char detalle[600], fecha[32], *p;
    time_t ahora = time(NULL);
    struct tm tm_ahora;
    va_list args;
    sqlite3 *db;
    FILE *f;

    va_start(args, formato);
    vsnprintf(detalle, sizeof(detalle), formato, args);
    va_end(args);

    /* Sin saltos de línea ni '|': nadie puede falsificar una línea nueva del log */
    for (p = detalle; *p; p++)
        if (*p == '\n' || *p == '\r' || *p == '|') *p = ' ';

    strftime(fecha, sizeof(fecha), "%Y-%m-%d %H:%M:%S", localtime_r(&ahora, &tm_ahora));
    if (!ip || !ip[0]) ip = "desconocida";

    if ((f = fopen("auditoria.log", "a")) != NULL)
    {
        fprintf(f, "%s | %s | %s | %s | %s\n", fecha, actor, ip, accion, detalle);
        fclose(f);
    }
    if (sqlite3_open("central.db", &db) == SQLITE_OK)
    {
        sqlite3_busy_timeout(db, 2000);
        char *sql = sqlite3_mprintf(
            "INSERT INTO AUDITORIA(FECHA, ACTOR, IP, ACCION, DETALLE) VALUES(%Q, %Q, %Q, %Q, %Q);",
            fecha, actor, ip, accion, detalle);
        sqlite3_exec(db, sql, NULL, NULL, NULL);
        sqlite3_free(sql);
    }
    sqlite3_close(db);
}

#endif
