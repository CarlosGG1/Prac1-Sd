/*
 * WM_WS_M (Monitor de la Watering Station) - Release 2
 *
 *   - Menú: ALTA / BAJA en WM_Registry (HTTPS), petición de TOKEN caducable y AUTENTICACIÓN en CENTRAL.
 *   - Al autenticarse recibe de CENTRAL la CLAVE DE SESIÓN (única para esta WS) y se la pasa a su Engine.
 *   - Es SERVIDOR de sockets de su Engine (WM_WS_E): le envía un HEARTBEAT cada segundo con el estado
 *     de la conexión con CENTRAL, y el Engine contesta OK o KO.
 *   - Cada 5 s informa a CENTRAL del estado de la estación. Todo lo que envía a CENTRAL va CIFRADO.
 *
 * Uso: WM_WS_M <Puerto_Monitor> <IP_Central> <Puerto_Central> <ID_WS> [Ubicacion]
 * Ej.: WM_WS_M 5001 127.0.0.1 8080 WS-01 "Parque Centro"
 *
 * Variables de entorno (opcionales):
 *   REGISTRY_HOST (por defecto IP_Central)  REGISTRY_PORT (8443)  REGISTRY_CERT (certs/servidor.crt)
 *   CRED_DIR (carpeta de la credencial, ".")  MONITOR_BIND (IP donde escucha al Engine, 127.0.0.1)
 */
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <errno.h>
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <string.h>
#include <signal.h>
#include <pthread.h>
#include <time.h>
#include <sys/stat.h>
#include <fcntl.h>

#include "wm_crypto.h"
#include "wm_https.h"

#define SEGUNDOS_TIMEOUT_ENGINE  2 /* el Engine debe contestar cada HEARTBEAT en 2 s */
#define SEGUNDOS_TIMEOUT_CENTRAL 3 /* CENTRAL debe contestar en 3 s */

#define ROJO     "\033[0;31m"
#define VERDE    "\033[0;32m"
#define AMARILLO "\033[0;33m"
#define NORMAL   "\033[0m"

/* Estado de la comunicación con CENTRAL (también se le comunica al Engine) */
enum { CENTRAL_OK, CENTRAL_CAIDA, CENTRAL_NO_COMPRENSIBLE, CENTRAL_SIN_CLAVE };
const char *NOMBRE_ESTADO_CENTRAL[] = {"OK", "CAIDA", "NO_COMPRENSIBLE", "SIN_CLAVE"};

int s_escucha = -1;

char *id_ws, *ubicacion, *ip_central, *puerto_central;
const char *registry_host, *registry_puerto, *registry_cert;
char ruta_credencial[300];

/* Datos compartidos entre el hilo del menú y el principal (protegidos por m_cred) */
pthread_mutex_t m_cred = PTHREAD_MUTEX_INITIALIZER;
char secreto[WM_TAM_HEX] = "";        /* credencial permanente del Registry (en disco, permisos 0600) */
char token[WM_TAM_HEX] = "";          /* último token caducable del Registry (solo en memoria) */
long token_expira = 0;
char clave_sesion[WM_TAM_HEX] = "";   /* clave de CENTRAL (solo en memoria) */
char clave_respaldo[WM_TAM_HEX] = ""; /* PRUEBA: clave buena guardada mientras se usa una cambiada */
int version_clave = 0;                /* cambia cada vez que cambia la clave: así se avisa al Engine */
int estado_central = CENTRAL_SIN_CLAVE;

/* Estado de la estación (lo escribe el bucle principal) */
volatile int engine_conectado = 0;
volatile int fuga = 0;

void finalizar(int senyal)
{
    (void)senyal;
    printf("\n[Monitor] Recibida la señal de fin\n");
    if (s_escucha != -1) close(s_escucha);
    exit(0);
}

/* Abre una conexión TCP con host:puerto. Lectura y escritura con tiempo máximo de 'timeout_seg'. */
int conectar(const char *host, const char *puerto, int timeout_seg)
{
    struct addrinfo pistas, *resultado, *p;
    int sock = -1;

    memset(&pistas, 0, sizeof(pistas));
    pistas.ai_family = AF_INET;
    pistas.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, puerto, &pistas, &resultado) != 0) return -1;

    for (p = resultado; p != NULL; p = p->ai_next)
    {
        sock = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (sock == -1) continue;
        /* Sin tiempo máximo, un read() o write() podría quedarse bloqueado si cae la red */
        struct timeval tv = {timeout_seg, 0};
        setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        if (connect(sock, p->ai_addr, p->ai_addrlen) == 0) break;
        close(sock);
        sock = -1;
    }
    freeaddrinfo(resultado);
    return sock;
}

/* Envía una trama a CENTRAL y lee su respuesta (una conexión por mensaje). 0 = bien, -1 = error. */
int hablar_con_central(const char *trama, char *respuesta, int tam)
{
    int sock = conectar(ip_central, puerto_central, SEGUNDOS_TIMEOUT_CENTRAL);
    if (sock == -1) return -1;
    if (write(sock, trama, strlen(trama)) <= 0)
    {
        close(sock);
        return -1;
    }
    int n = read(sock, respuesta, tam - 1);
    close(sock);
    if (n <= 0) return -1;
    respuesta[n] = '\0';
    return 0;
}

/* Cambia el estado de la comunicación con CENTRAL y lo muestra solo cuando cambia */
void poner_estado_central(int nuevo)
{
    pthread_mutex_lock(&m_cred);
    int anterior = estado_central;
    estado_central = nuevo;
    pthread_mutex_unlock(&m_cred);
    if (anterior == nuevo) return;

    switch (nuevo)
    {
    case CENTRAL_OK:
        printf(VERDE "[Monitor] Conexión con WM_Central restablecida." NORMAL "\n");
        break;
    case CENTRAL_CAIDA:
        printf(ROJO "[Monitor] Imposible conectar con WM_Central." NORMAL "\n");
        break;
    case CENTRAL_NO_COMPRENSIBLE:
        printf(ROJO "[Monitor] Mensajes con WM_Central no comprensibles (las claves no coinciden)." NORMAL "\n");
        break;
    case CENTRAL_SIN_CLAVE:
        printf(AMARILLO "[Monitor] Sin clave de sesión: estación FUERA DE SERVICIO. Usa la opción 2 para autenticarte." NORMAL "\n");
        break;
    }
}

void fijar_clave_sesion(const char *nueva)
{
    pthread_mutex_lock(&m_cred);
    snprintf(clave_sesion, sizeof(clave_sesion), "%s", nueva);
    clave_respaldo[0] = '\0';
    version_clave++;
    pthread_mutex_unlock(&m_cred);
}

/* Envía a CENTRAL un aviso (ESTADO, ALERTA o RECUPERADA) CIFRADO con la clave de sesión */
void notificar_central(const char *comando, const char *texto)
{
    char claro[200], cifrado[WM_MAX_CIFRADO], trama[WM_MAX_CIFRADO + 64], respuesta[WM_MAX_CIFRADO + 16];
    char clave[WM_TAM_HEX], aad[80], contestacion[WM_MAX_CLARO + 1];

    pthread_mutex_lock(&m_cred);
    snprintf(clave, sizeof(clave), "%s", clave_sesion);
    pthread_mutex_unlock(&m_cred);
    if (!clave[0])
    {
        poner_estado_central(CENTRAL_SIN_CLAVE);
        return;
    }

    snprintf(claro, sizeof(claro), "%s#%s", comando, texto);
    snprintf(aad, sizeof(aad), "SOCK|%s", id_ws);
    if (wm_cifrar(clave, aad, claro, cifrado, sizeof(cifrado)) != 0) return;
    snprintf(trama, sizeof(trama), "SEC#%s#%s", id_ws, cifrado);

    if (hablar_con_central(trama, respuesta, sizeof(respuesta)) != 0)
    {
        poner_estado_central(CENTRAL_CAIDA);
        return;
    }
    snprintf(aad, sizeof(aad), "SOCKR|%s", id_ws);
    if (strncmp(respuesta, "SEC#", 4) == 0 && wm_descifrar(clave, aad, respuesta + 4, contestacion, sizeof(contestacion)) == 0)
    {
        poner_estado_central(CENTRAL_OK);
        if (strcmp(comando, "ESTADO") != 0) printf("[Monitor] -> CENTRAL (%s, cifrado): %s\n", comando, contestacion);
    }
    else if (strcmp(respuesta, "ERROR#REVOCADA") == 0)
    {
        /* CENTRAL ha borrado la clave: solo se borra aquí si no ha cambiado entretanto */
        pthread_mutex_lock(&m_cred);
        int misma = (strcmp(clave, clave_sesion) == 0);
        pthread_mutex_unlock(&m_cred);
        if (misma)
        {
            fijar_clave_sesion("");
            printf(ROJO "[Monitor] CENTRAL ha REVOCADO la clave de esta estación." NORMAL "\n");
        }
        poner_estado_central(CENTRAL_SIN_CLAVE);
    }
    else if (strcmp(respuesta, "ERROR#NO_COMPRENSIBLE") == 0 || strncmp(respuesta, "SEC#", 4) == 0)
        /* No se borra la clave: cuando vuelvan a coincidir, la comunicación se recupera sola */
        poner_estado_central(CENTRAL_NO_COMPRENSIBLE);
    else
        fprintf(stderr, "[Monitor] Respuesta no válida de CENTRAL: %.60s\n", respuesta);
}

/* Texto del estado de la estación que se envía a CENTRAL */
void informar_estado(void)
{
    if (!engine_conectado) notificar_central("ESTADO", "KO - Engine no conectado");
    else if (fuga) notificar_central("ESTADO", "KO - Fuga detectada por sensor");
    else notificar_central("ESTADO", "OK");
}

/* ======================= REGISTRY (HTTPS) ======================= */

void cargar_credencial(void)
{
    FILE *f = fopen(ruta_credencial, "r");
    if (!f) return;
    if (fscanf(f, "%64s", secreto) != 1) secreto[0] = '\0';
    fclose(f);
}

void guardar_credencial(void)
{
    /* 0600: solo el propietario puede leer el fichero */
    int fd = open(ruta_credencial, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd == -1 || write(fd, secreto, strlen(secreto)) != (ssize_t)strlen(secreto))
        fprintf(stderr, "[Monitor] No se pudo guardar la credencial en %s\n", ruta_credencial);
    if (fd != -1) close(fd);
}

/* Extrae el valor de "campo" de un JSON sencillo (texto entre comillas o número) */
int leer_json(const char *json, const char *campo, char *valor, int tam)
{
    char buscado[64];
    snprintf(buscado, sizeof(buscado), "\"%s\"", campo);
    const char *p = strstr(json, buscado);
    if (!p || !(p = strchr(p + strlen(buscado), ':'))) return -1;
    p++;
    while (*p == ' ') p++;
    const char *fin;
    if (*p == '"') fin = strchr(++p, '"');
    else fin = p + strspn(p, "0123456789.-");
    if (!fin || fin == p || fin - p >= tam) return -1;
    memcpy(valor, p, fin - p);
    valor[fin - p] = '\0';
    return 0;
}

/* Copia un texto quitando lo que rompería el JSON */
void texto_para_json(const char *origen, char *destino, int tam)
{
    int j = 0;
    for (; *origen && j < tam - 1; origen++)
        if (*origen != '"' && *origen != '\\' && (unsigned char)*origen >= 32) destino[j++] = *origen;
    destino[j] = '\0';
}

/* Petición al Registry. Muestra un mensaje claro si no responde. Devuelve el código HTTP o -1. */
int llamar_registry(const char *metodo, const char *ruta, const char *con_secreto, const char *cuerpo,
                    char *contestacion, int tam)
{
    int codigo = wm_https(registry_host, registry_puerto, registry_cert, metodo, ruta, con_secreto, cuerpo, contestacion, tam);
    if (codigo == -1)
        printf(ROJO "[Monitor] WM_Registry no responde (%s:%s)." NORMAL "\n", registry_host, registry_puerto);
    return codigo;
}

void registrar_alta(void)
{
    char cuerpo[256], contestacion[1024], ub[100];

    texto_para_json(ubicacion, ub, sizeof(ub));
    snprintf(cuerpo, sizeof(cuerpo), "{\"id\": \"%s\", \"ubicacion\": \"%s\"}", id_ws, ub);
    int codigo = llamar_registry("POST", "/api/estaciones", NULL, cuerpo, contestacion, sizeof(contestacion));
    if (codigo == 201 && leer_json(contestacion, "secreto", secreto, sizeof(secreto)) == 0)
    {
        guardar_credencial();
        printf(VERDE "[Monitor] ALTA correcta. Credencial del Registry recibida y guardada." NORMAL "\n");
    }
    else if (codigo != -1)
        printf(ROJO "[Monitor] ALTA rechazada (código %d): %s" NORMAL "\n", codigo, contestacion);
}

/* Peticiones que necesitan la credencial: baja, comprobación y cambio de ubicación */
int pedir_al_registry(const char *metodo, const char *sufijo, const char *cuerpo)
{
    char ruta[128], contestacion[1024];
    snprintf(ruta, sizeof(ruta), "/api/estaciones/%s%s", id_ws, sufijo);
    int codigo = llamar_registry(metodo, ruta, secreto, cuerpo, contestacion, sizeof(contestacion));
    if (codigo != -1) printf("[Monitor] Registry responde %d: %s\n", codigo, contestacion);
    return codigo;
}

/* Pide al Registry un TOKEN caducable (de un solo uso) para autenticarse en CENTRAL. 0 = bien. */
int pedir_token(void)
{
    char ruta[128], contestacion[1024], nuevo[WM_TAM_HEX], expira[32] = "0", segundos[16] = "?";

    if (!secreto[0])
    {
        printf(AMARILLO "[Monitor] Esta estación no está dada de alta: primero la opción 1." NORMAL "\n");
        return -1;
    }
    snprintf(ruta, sizeof(ruta), "/api/estaciones/%s/token", id_ws);
    int codigo = llamar_registry("POST", ruta, secreto, "", contestacion, sizeof(contestacion));
    if (codigo == 200 && leer_json(contestacion, "token", nuevo, sizeof(nuevo)) == 0)
    {
        leer_json(contestacion, "expira", expira, sizeof(expira));
        leer_json(contestacion, "valido_segundos", segundos, sizeof(segundos));
        pthread_mutex_lock(&m_cred);
        snprintf(token, sizeof(token), "%s", nuevo);
        token_expira = atol(expira);
        pthread_mutex_unlock(&m_cred);
        printf(VERDE "[Monitor] Token recibido del Registry (válido %s s, un solo uso)." NORMAL "\n", segundos);
        return 0;
    }
    if (codigo != -1) printf(ROJO "[Monitor] El Registry no entrega el token (código %d): %s" NORMAL "\n", codigo, contestacion);
    return -1;
}

/* ======================= AUTENTICACIÓN EN CENTRAL ======================= */

/* Demuestra a CENTRAL que se conoce el token SIN enviarlo: se cifra "AUTENTICAR" con él */
void autenticar_con_token(void)
{
    char cifrado[WM_MAX_CIFRADO], trama[WM_MAX_CIFRADO + 64], respuesta[WM_MAX_CIFRADO + 16];
    char nueva[WM_MAX_CLARO + 1], aad[80], clave_cif[WM_TAM_HEX];

    pthread_mutex_lock(&m_cred);
    snprintf(clave_cif, sizeof(clave_cif), "%s", token);
    long expira = token_expira;
    pthread_mutex_unlock(&m_cred);

    if (!clave_cif[0])
    {
        /* Sin token se intenta con uno inventado: CENTRAL debe denegarlo */
        printf(AMARILLO "[Monitor] No hay token del Registry: se intenta igualmente (CENTRAL debería denegarlo)." NORMAL "\n");
        wm_generar_clave_hex(clave_cif);
    }
    else if (expira < (long)time(NULL))
        printf(AMARILLO "[Monitor] Aviso: el token caducó hace %ld s." NORMAL "\n", (long)time(NULL) - expira);

    snprintf(aad, sizeof(aad), "AUTH|%s", id_ws);
    if (wm_cifrar(clave_cif, aad, "AUTENTICAR", cifrado, sizeof(cifrado)) != 0) return;
    snprintf(trama, sizeof(trama), "AUTH#%s#%s", id_ws, cifrado);

    if (hablar_con_central(trama, respuesta, sizeof(respuesta)) != 0)
    {
        poner_estado_central(CENTRAL_CAIDA);
        return;
    }
    snprintf(aad, sizeof(aad), "AUTHOK|%s", id_ws);
    if (strncmp(respuesta, "OK#", 3) == 0 && wm_descifrar(clave_cif, aad, respuesta + 3, nueva, sizeof(nueva)) == 0 &&
        strlen(nueva) == 2 * WM_TAM_CLAVE)
    {
        fijar_clave_sesion(nueva);
        printf(VERDE "[Monitor] AUTENTICADA. Clave de sesión recibida (cifrada). El token ya no sirve." NORMAL "\n");
        informar_estado(); /* CENTRAL conoce enseguida el estado real (por ejemplo, si falta el Engine) */
    }
    else
        printf(ROJO "[Monitor] CENTRAL deniega la autenticación: %.80s" NORMAL "\n", respuesta);

    pthread_mutex_lock(&m_cred);
    token[0] = '\0'; /* el token es de un solo uso */
    pthread_mutex_unlock(&m_cred);
}

/* Opción normal: token nuevo + autenticación */
void autenticar(void)
{
    if (!secreto[0])
    {
        /* Sin alta no hay token: se intenta igualmente para que CENTRAL muestre la denegación */
        printf(AMARILLO "[Monitor] Esta estación no está dada de alta en el Registry." NORMAL "\n");
        autenticar_con_token();
        return;
    }
    if (pedir_token() == 0) autenticar_con_token();
}

/* PRUEBA: cambia la clave SOLO en esta estación (Monitor y Engine). CENTRAL no podrá entender sus mensajes. */
void simular_clave_erronea(void)
{
    pthread_mutex_lock(&m_cred);
    if (!clave_sesion[0] || clave_respaldo[0])
    {
        pthread_mutex_unlock(&m_cred);
        printf("[Monitor] No hay clave o ya está cambiada.\n");
        return;
    }
    snprintf(clave_respaldo, sizeof(clave_respaldo), "%s", clave_sesion);
    wm_generar_clave_hex(clave_sesion);
    version_clave++;
    pthread_mutex_unlock(&m_cred);
    printf(AMARILLO "[Monitor] PRUEBA: clave cambiada solo en la estación. Opción 9 para restaurarla." NORMAL "\n");
}

void restaurar_clave(void)
{
    pthread_mutex_lock(&m_cred);
    if (!clave_respaldo[0])
    {
        pthread_mutex_unlock(&m_cred);
        printf("[Monitor] No hay ninguna clave cambiada que restaurar.\n");
        return;
    }
    snprintf(clave_sesion, sizeof(clave_sesion), "%s", clave_respaldo);
    clave_respaldo[0] = '\0';
    version_clave++;
    pthread_mutex_unlock(&m_cred);
    printf(VERDE "[Monitor] Clave original restaurada. La comunicación se recuperará en unos segundos." NORMAL "\n");
}

void mostrar_menu(void)
{
    printf("---- Menú del Monitor (%s) ----\n", id_ws);
    printf("  1 = ALTA en el Registry\n");
    printf("  2 = AUTENTICAR en CENTRAL (pide un token nuevo al Registry y lo usa)\n");
    printf("  3 = BAJA en el Registry\n");
    printf("  4 = comprobar mi credencial en el Registry\n");
    printf("  5 = modificar mi ubicación en el Registry (5 <texto>)\n");
    printf("  6 = pedir solo un token al Registry (sin usarlo)\n");
    printf("  7 = autenticar con el último token pedido (prueba de token caducado / ya usado)\n");
    printf("  8 = PRUEBA: cambiar la clave de sesión solo en la estación\n");
    printf("  9 = PRUEBA: restaurar la clave de sesión correcta\n");
    printf("  m = ver este menú\n");
}

void *menu_monitor(void *arg)
{
    char linea[160];
    (void)arg;

    mostrar_menu();
    while (fgets(linea, sizeof(linea), stdin) != NULL)
    {
        linea[strcspn(linea, "\r\n")] = '\0';
        switch (linea[0])
        {
        case '1': registrar_alta(); break;
        case '2': autenticar(); break;
        case '3':
            if (pedir_al_registry("DELETE", "", "") == 200)
            {
                secreto[0] = '\0';
                unlink(ruta_credencial);
                fijar_clave_sesion("");
                printf("[Monitor] Estación dada de BAJA.\n");
            }
            break;
        case '4': pedir_al_registry("POST", "/autenticacion", ""); break;
        case '5':
            if (strlen(linea) > 2)
            {
                char cuerpo[200], ub[100];
                texto_para_json(linea + 2, ub, sizeof(ub));
                snprintf(cuerpo, sizeof(cuerpo), "{\"ubicacion\": \"%s\"}", ub);
                pedir_al_registry("PUT", "", cuerpo);
            }
            break;
        case '6': pedir_token(); break;
        case '7': autenticar_con_token(); break;
        case '8': simular_clave_erronea(); break;
        case '9': restaurar_clave(); break;
        case 'm': mostrar_menu(); break;
        }
    }
    return NULL; /* sin teclado (Docker sin -it) el Monitor sigue funcionando */
}

/* ======================= PROGRAMA PRINCIPAL ======================= */

int main(int argc, char *argv[])
{
    char trama[256], respuesta[256];
    pthread_t hilo_menu;
    struct sockaddr_in dir_servidor, dir_cliente;
    socklen_t long_dir_cliente;
    int s2, n;

    if (argc != 5 && argc != 6)
    {
        fprintf(stderr, "Error. Faltan argumentos\n");
        fprintf(stderr, "Sintaxis: %s <Puerto_Monitor> <IP_Central> <Puerto_Central> <ID_WS> [Ubicacion]\n", argv[0]);
        fprintf(stderr, "Ejemplo : %s 5001 127.0.0.1 8080 WS-01 \"Parque Centro\"\n", argv[0]);
        return 1;
    }
    char *puerto_monitor = argv[1];
    ip_central = argv[2];
    puerto_central = argv[3];
    id_ws = argv[4];
    ubicacion = (argc == 6) ? argv[5] : "Sin ubicacion";

    setvbuf(stdout, NULL, _IOLBF, 0);
    signal(SIGINT, finalizar);
    signal(SIGTERM, finalizar);
    /* Si el Engine cae, escribir en su socket genera SIGPIPE, que por defecto mata el proceso.
     * Se ignora para tratar el error en el código (write devuelve -1). */
    signal(SIGPIPE, SIG_IGN);

    /* Paso 1: credenciales y menú */
    registry_host = getenv("REGISTRY_HOST") ? getenv("REGISTRY_HOST") : ip_central;
    registry_puerto = getenv("REGISTRY_PORT") ? getenv("REGISTRY_PORT") : "8443";
    registry_cert = getenv("REGISTRY_CERT") ? getenv("REGISTRY_CERT") : "certs/servidor.crt";
    snprintf(ruta_credencial, sizeof(ruta_credencial), "%s/cred_%s.txt", getenv("CRED_DIR") ? getenv("CRED_DIR") : ".", id_ws);
    cargar_credencial();
    printf("[Monitor] %s. Para dar servicio usa la opción 2 (autenticar).\n",
           secreto[0] ? "Credencial del Registry encontrada en disco" : "Sin credencial: primero la opción 1 (alta)");
    pthread_create(&hilo_menu, NULL, menu_monitor, NULL);

    /* Paso 2: servidor de sockets para el Engine. Por defecto solo en 127.0.0.1: la clave de sesión
     * que se le pasa al Engine no sale de la máquina. */
    const char *ip_bind = getenv("MONITOR_BIND") ? getenv("MONITOR_BIND") : "127.0.0.1";
    s_escucha = socket(AF_INET, SOCK_STREAM, 0);
    if (s_escucha == -1) return 1;
    int opcion = 1;
    setsockopt(s_escucha, SOL_SOCKET, SO_REUSEADDR, &opcion, sizeof(opcion));
    memset(&dir_servidor, 0, sizeof(dir_servidor));
    dir_servidor.sin_family = AF_INET;
    dir_servidor.sin_port = htons(atoi(puerto_monitor));
    if (inet_pton(AF_INET, ip_bind, &dir_servidor.sin_addr) != 1) dir_servidor.sin_addr.s_addr = INADDR_ANY;
    if (bind(s_escucha, (struct sockaddr *)&dir_servidor, sizeof(dir_servidor)) == -1)
    {
        fprintf(stderr, "Error en bind (¿puerto %s ocupado?)\n", puerto_monitor);
        close(s_escucha);
        return 1;
    }
    if (listen(s_escucha, 4) == -1)
    {
        fprintf(stderr, "Error en listen\n");
        close(s_escucha);
        return 1;
    }

    /* Mientras espera al Engine, accept() se despierta cada 5 s para seguir informando a CENTRAL
     * (la estación sin Engine se considera averiada: KO, no desconectada). */
    struct timeval tv_espera = {5, 0};
    setsockopt(s_escucha, SOL_SOCKET, SO_RCVTIMEO, &tv_espera, sizeof(tv_espera));
    int aviso_espera = 0;

    while (1) /* bucle exterior: espera al Engine (y a que vuelva si se cae) */
    {
        if (!aviso_espera)
        {
            printf("[Monitor] Esperando al Engine en %s:%s...\n", ip_bind, puerto_monitor);
            aviso_espera = 1;
        }
        long_dir_cliente = sizeof(dir_cliente);
        s2 = accept(s_escucha, (struct sockaddr *)&dir_cliente, &long_dir_cliente);
        if (s2 == -1)
        {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK)
            {
                informar_estado();
                continue;
            }
            break;
        }
        aviso_espera = 0;

        struct timeval tv = {SEGUNDOS_TIMEOUT_ENGINE, 0};
        setsockopt(s2, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

        /* El Engine no conoce su ID: se lo asigna el Monitor */
        printf("[Monitor] Engine conectado. Le asigno el ID %s.\n", id_ws);
        snprintf(trama, sizeof(trama), "ASIGNACION#%s", id_ws);
        if (write(s2, trama, strlen(trama)) <= 0 || read(s2, respuesta, sizeof(respuesta) - 1) <= 0)
        {
            fprintf(stderr, "[Monitor] El Engine no confirmó la asignación. Cierro la conexión.\n");
            close(s2);
            continue;
        }

        int segundos = 0;
        int version_enviada = -1; /* -1: este Engine todavía no tiene la clave */
        while (1) /* bucle interior: un HEARTBEAT por segundo */
        {
            /* Si la clave ha cambiado, se le pasa al Engine */
            char orden_clave[WM_TAM_HEX + 8] = "", latido[64];
            pthread_mutex_lock(&m_cred);
            if (version_enviada != version_clave)
            {
                version_enviada = version_clave;
                snprintf(orden_clave, sizeof(orden_clave), "CLAVE#%s", clave_sesion);
            }
            snprintf(latido, sizeof(latido), "HEARTBEAT#%s", NOMBRE_ESTADO_CENTRAL[estado_central]);
            pthread_mutex_unlock(&m_cred);
            if (orden_clave[0] &&
                (write(s2, orden_clave, strlen(orden_clave)) <= 0 || read(s2, respuesta, sizeof(respuesta) - 1) <= 0))
                version_enviada = -1; /* el HEARTBEAT de abajo detectará la caída */

            n = (write(s2, latido, strlen(latido)) <= 0) ? -1 : read(s2, respuesta, sizeof(respuesta) - 1);

            if (n <= 0) /* el Engine no contesta o se ha desconectado */
            {
                fprintf(stderr, ROJO "[Monitor] Engine sin respuesta o desconectado" NORMAL "\n");
                if (engine_conectado)
                {
                    engine_conectado = 0;
                    notificar_central("ALERTA", "Engine sin respuesta");
                }
                break; /* vuelve al accept() a esperar a que el Engine reconecte */
            }
            respuesta[n] = '\0';

            int ko = (strstr(respuesta, "KO") != NULL);
            if (!engine_conectado)
            {
                engine_conectado = 1;
                fuga = ko;
                notificar_central(ko ? "ALERTA" : "RECUPERADA", ko ? "Fuga detectada por sensor" : "Engine conectado");
            }
            else if (ko && !fuga)
            {
                fuga = 1;
                printf(ROJO "[Monitor] ALERTA: fuga detectada en %s" NORMAL "\n", id_ws);
                notificar_central("ALERTA", "Fuga detectada por sensor");
            }
            else if (!ko && fuga)
            {
                fuga = 0;
                printf(VERDE "[Monitor] Avería resuelta en %s" NORMAL "\n", id_ws);
                notificar_central("RECUPERADA", "Averia resuelta");
            }

            /* Cada 5 s se informa a CENTRAL del estado (también sirve de señal de vida) */
            if (++segundos % 5 == 0) informar_estado();
            sleep(1);
        }
        close(s2);
    }

    close(s_escucha);
    printf("[Monitor] Socket cerrado. Monitorización finalizada\n");
    return 0;
}
