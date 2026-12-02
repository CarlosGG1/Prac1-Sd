/*
 * wm_https.h - Cliente HTTPS mínimo (OpenSSL) para que el Monitor hable con WM_Registry.
 * El certificado del servidor se VERIFICA siempre: tiene que ser el nuestro (fichero 'ca')
 * y estar emitido para la IP a la que nos conectamos. Sin eso habría riesgo de MITM.
 */
#ifndef WM_HTTPS_H
#define WM_HTTPS_H

#include <openssl/ssl.h>
#include <openssl/err.h>
#include <openssl/x509v3.h>

/* Usa la función conectar() de WM_WS_M.c para abrir el socket TCP. */
int conectar(const char *host, const char *puerto, int timeout_seg);

/* Hace una petición. Devuelve el código HTTP (200, 201, 401...) o -1 si falla la conexión o el TLS.
 * 'secreto' puede ser NULL y 'cuerpo' (JSON) puede ser "". En 'contestacion' queda el JSON recibido. */
static int wm_https(const char *host, const char *puerto, const char *ca, const char *metodo,
                    const char *ruta, const char *secreto, const char *cuerpo,
                    char *contestacion, int tam)
{
    SSL_CTX *ctx = NULL;
    SSL *ssl = NULL;
    int sock = -1, codigo = -1, n, total = 0;
    char peticion[1024], recibido[4096], cabecera[128] = "";
    struct in_addr ip;

    contestacion[0] = '\0';
    ctx = SSL_CTX_new(TLS_client_method());
    if (!ctx) goto fin;
    SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);     /* nada de versiones antiguas */
    if (SSL_CTX_load_verify_locations(ctx, ca, NULL) != 1)  /* en quién confiamos */
    {
        fprintf(stderr, "[HTTPS] No se puede leer el certificado '%s'\n", ca);
        goto fin;
    }
    SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, NULL);         /* verificación obligatoria */

    sock = conectar(host, puerto, 5);
    if (sock == -1) goto fin;
    ssl = SSL_new(ctx);
    if (!ssl) goto fin;

    /* El certificado debe estar emitido para ESTE host (IP o nombre) */
    if (inet_pton(AF_INET, host, &ip) == 1)
        X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl), host);
    else
    {
        SSL_set1_host(ssl, host);
        SSL_set_tlsext_host_name(ssl, host);
    }
    SSL_set_fd(ssl, sock);
    if (SSL_connect(ssl) != 1)                              /* handshake TLS */
    {
        fprintf(stderr, "[HTTPS] Falló el handshake TLS (¿certificado incorrecto?)\n");
        ERR_print_errors_fp(stderr);
        goto fin;
    }
    printf("[HTTPS] Canal seguro establecido (%s, %s)\n", SSL_get_version(ssl), SSL_get_cipher(ssl));

    if (secreto && secreto[0]) snprintf(cabecera, sizeof(cabecera), "X-WS-Secreto: %s\r\n", secreto);
    n = snprintf(peticion, sizeof(peticion),
                 "%s %s HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\n%s"
                 "Content-Length: %zu\r\nConnection: close\r\n\r\n%s",
                 metodo, ruta, host, cabecera, strlen(cuerpo), cuerpo);
    if (n >= (int)sizeof(peticion) || SSL_write(ssl, peticion, n) != n) goto fin;

    /* Con "Connection: close" leemos hasta que el servidor cierre */
    while (total < (int)sizeof(recibido) - 1 &&
           (n = SSL_read(ssl, recibido + total, sizeof(recibido) - 1 - total)) > 0)
        total += n;
    recibido[total] = '\0';

    if (sscanf(recibido, "HTTP/%*s %d", &codigo) != 1) codigo = -1;
    char *json = strstr(recibido, "\r\n\r\n");
    if (json) snprintf(contestacion, tam, "%s", json + 4);

fin:
    if (ssl) SSL_free(ssl);
    if (sock != -1) close(sock);
    if (ctx) SSL_CTX_free(ctx);
    return codigo;
}

#endif
