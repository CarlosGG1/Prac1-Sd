/*
 * WM_WS_E  (Engine de la Watering Station)
 *
 * Simula el caudalímetro y la electroválvula de la estación. Hace TRES cosas a la vez:
 *   - Hilo "monitor":  es CLIENTE de sockets de su Monitor (WM_WS_M). El Monitor le asigna el ID
 *                      y le manda cada segundo HEARTBEAT#<estado de CENTRAL>; el Engine contesta OK o KO.
 *   - Hilo "teclado":  menú de la estación (iniciar riego, finalizar, simular fuga, reparar).
 *   - Hilo principal:  escucha por Kafka las órdenes de CENTRAL (ABRIR / CERRAR) y, mientras
 *                      riega, publica cada segundo el caudal y el volumen acumulado.
 *
 * Release 2: el Monitor le entrega la CLAVE DE SESIÓN. Todo lo que envía y recibe por Kafka va
 * CIFRADO con ella (AES-256-GCM). Sin clave no riega.
 *
 * Uso: WM_WS_E <IP_Broker> <Puerto_Broker> <IP_Monitor> <Puerto_Monitor>
 * Ej.: WM_WS_E 127.0.0.1 9092 127.0.0.1 5000
 */
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>
#include <string.h>
#include <signal.h>
#include <pthread.h>
#include <time.h>

#include "wm_kafka.h"
#include "wm_crypto.h"

/*
 * Estado compartido entre hilos (todos los hilos de un proceso comparten las variables globales;
 * por eso aquí NO usamos fork(): un proceso hijo tendría su propia copia y no vería los cambios).
 */
volatile int estado_salud = 1;        /* 1 = OK, 0 = KO (fuga) */
volatile int monitor_ok = 0;          /* 1 = conectado con su Monitor; 0 = sin Monitor: la estación está AVERIADA */
volatile int monitor_perdido = 0;     /* 1 si el Monitor estaba conectado y se ha caído (para avisar al recuperarlo) */
volatile int pedir_riego_manual = 0;  /* el teclado pide iniciar un riego desde la propia estación */
volatile int pedir_fin_manual = 0;    /* el teclado pide finalizar el riego en curso */

char id_estacion[64] = "";            /* lo asigna el Monitor al conectar */
pthread_mutex_t m_id = PTHREAD_MUTEX_INITIALIZER; /* protege id_estacion y clave_sesion (los escribe un hilo y los lee otro) */
char clave_sesion[WM_TAM_HEX] = "";   /* clave de CENTRAL que nos pasa el Monitor (solo en memoria) */
volatile int parada_clima = 0;        /* 1 = CENTRAL ha ordenado parar por la meteorología */
char estado_central[24] = "";         /* lo que el Monitor sabe de CENTRAL: OK, CAIDA, NO_COMPRENSIBLE, SIN_CLAVE */
int ordenes_ilegibles = 0;            /* 1 = la última orden de CENTRAL no se pudo descifrar */

/* Estado del riego (solo lo toca el hilo principal) */
int regando = 0;
char operario_riego[64] = "";
time_t inicio_riego = 0;
int duracion_riego = 0;
double volumen_riego = 0.0;
time_t ultimo_tick = 0;

rd_kafka_t *productor;

void obtener_clave(char *destino, int tam)
{
	pthread_mutex_lock(&m_id);
	snprintf(destino, tam, "%s", clave_sesion);
	pthread_mutex_unlock(&m_id);
}

void obtener_id(char *destino, int tam)
{
	pthread_mutex_lock(&m_id);
	snprintf(destino, tam, "%s", id_estacion);
	pthread_mutex_unlock(&m_id);
}

/* Abre una conexión TCP con host:puerto (acepta IP o nombre de host). Devuelve el socket o -1. */
int conectar(const char *host, const char *puerto)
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
		if (connect(sock, p->ai_addr, p->ai_addrlen) == 0) break;
		close(sock);
		sock = -1;
	}
	freeaddrinfo(resultado);
	return sock;
}

/* ======================= HILO DEL TECLADO ======================= */

void *leer_teclado(void *arg)
{
	char linea[64];

	printf("[Engine] Menú de la estación (letra + Enter):\n");
	printf("         i = INICIAR riego manual | f = FINALIZAR riego | k = simular FUGA | r = fuga REPARADA\n");
	while (fgets(linea, sizeof(linea), stdin) != NULL)
	{
		switch (linea[0])
		{
		case 'i': case 'I':
			pedir_riego_manual = 1;
			break;
		case 'f': case 'F':
			pedir_fin_manual = 1;
			break;
		case 'k': case 'K':
			estado_salud = 0;
			printf("[Engine] \033[0;31m¡Fuga simulada! El estado pasa a KO.\033[0m\n");
			break;
		case 'r': case 'R':
			estado_salud = 1;
			printf("[Engine] \033[0;32mFuga reparada. El estado vuelve a OK.\033[0m\n");
			break;
		}
	}
	return NULL; /* stdin cerrado (por ejemplo, Docker sin -it): el Engine sigue funcionando sin teclado */
}

/* ======================= HILO DEL MONITOR (SOCKETS) ======================= */

/* Muestra el estado de la conexión con CENTRAL (lo informa el Monitor) solo cuando cambia */
void mostrar_estado_central(const char *nuevo)
{
	if (strcmp(nuevo, estado_central) == 0) return;
	int habia_estado = estado_central[0] != '\0';
	snprintf(estado_central, sizeof(estado_central), "%s", nuevo);
	if (strcmp(nuevo, "OK") == 0)
	{
		if (habia_estado) printf("[Engine] \033[0;32mConexión con WM_Central restablecida.\033[0m\n");
	}
	else if (strcmp(nuevo, "CAIDA") == 0)
		printf("[Engine] \033[0;31mImposible conectar con WM_Central.\033[0m\n");
	else if (strcmp(nuevo, "NO_COMPRENSIBLE") == 0)
		printf("[Engine] \033[0;31mMensajes con WM_Central no comprensibles.\033[0m\n");
	else if (strcmp(nuevo, "SIN_CLAVE") == 0)
		printf("[Engine] \033[0;33mEstación sin autenticar en WM_Central: FUERA DE SERVICIO.\033[0m\n");
}

char *ip_monitor, *puerto_monitor;

void *atender_monitor(void *arg)
{
	char mensaje[1024];
	int s, n;

	/* Conectar con el Monitor y atenderlo; si se cae, reintentar */
	while (1)
	{
		s = conectar(ip_monitor, puerto_monitor);
		if (s == -1)
		{
			fprintf(stderr, "[Engine] Monitor %s:%s no disponible. Reintentando en 2 s...\n", ip_monitor, puerto_monitor);
			sleep(2);
			continue;
		}
		printf("[Engine] Conectado con el Monitor (%s:%s).\n", ip_monitor, puerto_monitor);
		monitor_ok = 1;
		if (monitor_perdido)
		{
			monitor_perdido = 0;
			printf("[Engine] \033[0;32mMonitor recuperado: la estación vuelve a admitir riegos.\033[0m\n");
		}

		while ((n = read(s, mensaje, sizeof(mensaje) - 1)) > 0)
		{
			mensaje[n] = '\0';
			mensaje[strcspn(mensaje, "\r\n")] = '\0';

			if (strncmp(mensaje, "ASIGNACION#", 11) == 0)
			{
				/* El Monitor nos dice con qué ID está dada de alta esta estación */
				pthread_mutex_lock(&m_id);
				snprintf(id_estacion, sizeof(id_estacion), "%s", mensaje + 11);
				pthread_mutex_unlock(&m_id);
				printf("[Engine] ID asignado por el Monitor: %s\n", mensaje + 11);
				write(s, "STATUS#OK", strlen("STATUS#OK"));
			}
			else if (strncmp(mensaje, "CLAVE#", 6) == 0)
			{
				/* Clave nueva, o vacía si CENTRAL la ha revocado */
				pthread_mutex_lock(&m_id);
				if (strcmp(clave_sesion, mensaje + 6) != 0)
				{
					snprintf(clave_sesion, sizeof(clave_sesion), "%s", mensaje + 6);
					parada_clima = 0; /* con clave nueva manda lo que diga CENTRAL a partir de ahora */
					if (clave_sesion[0])
						printf("[Engine] \033[0;32mClave de sesión recibida: canal cifrado listo.\033[0m\n");
					else
						printf("[Engine] \033[0;31mSin clave de sesión: FUERA DE SERVICIO.\033[0m\n");
				}
				pthread_mutex_unlock(&m_id);
				write(s, "STATUS#OK", strlen("STATUS#OK"));
			}
			else if (strncmp(mensaje, "HEARTBEAT", 9) == 0)
			{
				if (mensaje[9] == '#') mostrar_estado_central(mensaje + 10);
				const char *resp = (estado_salud == 1) ? "STATUS#OK" : "STATUS#KO#FUGA_DETECTADA";
				write(s, resp, strlen(resp));
			}
			else
			{
				write(s, "STATUS#ERROR#Comando desconocido", strlen("STATUS#ERROR#Comando desconocido"));
			}
		}

		printf("[Engine] Conexión con el Monitor perdida.\n");
		monitor_ok = 0;
		monitor_perdido = 1;
		printf("[Engine] \033[0;31mESTACIÓN AVERIADA: sin Monitor no se admiten nuevos riegos (un riego en curso termina).\033[0m\n");
		close(s);
		sleep(2);
	}
	return NULL;
}

/* ======================= RIEGO (HILO PRINCIPAL) ======================= */

/* Cifra con la clave de sesión y publica en eventos_ws. La clave Kafka (ID) va en claro. */
void publicar_evento(const char *ws, const char *mensaje)
{
	char clave[WM_TAM_HEX], aad[80], cifrado[WM_MAX_CIFRADO];

	obtener_clave(clave, sizeof(clave));
	snprintf(aad, sizeof(aad), "EVENTO|%s", ws);
	if (wm_cifrar(clave, aad, mensaje, cifrado, sizeof(cifrado)) != 0)
	{
		printf("[Engine] Sin clave de sesión: no se puede enviar nada a CENTRAL.\n");
		return;
	}
	kafka_publicar(productor, TOPIC_EVENTOS, ws, cifrado);
}

/* Cierra la electroválvula y avisa de que el riego ha terminado: FIN#ws#op#volumen#segundos#motivo */
void terminar_riego(const char *ws, const char *motivo)
{
	char mensaje[256];
	int segundos = (int)(time(NULL) - inicio_riego);

	snprintf(mensaje, sizeof(mensaje), "FIN#%s#%s#%.1f#%d#%s", ws, operario_riego, volumen_riego, segundos, motivo);
	publicar_evento(ws, mensaje);
	printf("[Engine] \033[0;34mElectroválvula CERRADA. Riego finalizado (%s): %.1f L en %d s\033[0m\n", motivo, volumen_riego, segundos);
	regando = 0;
	if (parada_clima) printf("[Engine] \033[0;33mAlerta meteorológica activa: estación FUERA DE SERVICIO.\033[0m\n");
}

/* Orden recibida de CENTRAL: ABRIR#ws#operario#segundos | CERRAR#ws#operario */
void procesar_orden(const char *payload, size_t len, const char *mi_id)
{
	char cifrado[WM_MAX_CIFRADO], buffer[WM_MAX_CLARO + 1], clave[WM_TAM_HEX], aad[80];
	char *campos[5];

	if (len >= sizeof(cifrado)) return;
	memcpy(cifrado, payload, len);
	cifrado[len] = '\0';

	obtener_clave(clave, sizeof(clave));
	snprintf(aad, sizeof(aad), "ORDEN|%s", mi_id);
	if (wm_descifrar(clave, aad, cifrado, buffer, sizeof(buffer)) != 0)
	{
		/* Se avisa una vez; si siguen llegando órdenes ilegibles no se repite el mensaje */
		if (!ordenes_ilegibles)
			printf("\033[0;31m[Engine] Mensajes con WM_Central no comprensibles: orden rechazada (clave distinta o mensaje falso).\033[0m\n");
		ordenes_ilegibles = 1;
		return;
	}
	if (ordenes_ilegibles)
	{
		ordenes_ilegibles = 0;
		printf("\033[0;32m[Engine] Las órdenes de WM_Central vuelven a ser comprensibles.\033[0m\n");
	}
	int n = dividir_campos(buffer, campos, 5);

	if (strcmp(campos[0], "PARADA_CLIMA") == 0)
	{
		parada_clima = 1;
		printf("[Engine] \033[0;33mPARADA por meteorología: %s\033[0m\n",
		       regando ? "el riego en curso termina y después FUERA DE SERVICIO" : "FUERA DE SERVICIO");
		return;
	}
	if (strcmp(campos[0], "RESTAURAR") == 0)
	{
		parada_clima = 0;
		printf("[Engine] \033[0;32mFin de la alerta meteorológica: estación restaurada.\033[0m\n");
		return;
	}
	if (n < 3 || strcmp(campos[1], mi_id) != 0) return;

	if (strcmp(campos[0], "ABRIR") == 0 && n >= 4)
	{
		char evento[256];

		if (regando)
		{
			snprintf(evento, sizeof(evento), "FIN#%s#%s#0#0#RECHAZADO_OCUPADA", mi_id, campos[2]);
			publicar_evento(mi_id, evento);
			printf("[Engine] Orden ABRIR rechazada: ya estoy regando.\n");
		}
		else if (estado_salud == 0)
		{
			snprintf(evento, sizeof(evento), "FIN#%s#%s#0#0#RECHAZADO_FUGA", mi_id, campos[2]);
			publicar_evento(mi_id, evento);
			printf("[Engine] Orden ABRIR rechazada: hay una fuga.\n");
		}
		else if (parada_clima)
		{
			snprintf(evento, sizeof(evento), "FIN#%s#%s#0#0#RECHAZADO_CLIMA", mi_id, campos[2]);
			publicar_evento(mi_id, evento);
			printf("[Engine] Orden ABRIR rechazada: alerta meteorológica.\n");
		}
		else if (!monitor_ok)
		{
			snprintf(evento, sizeof(evento), "FIN#%s#%s#0#0#RECHAZADO_AVERIADA", mi_id, campos[2]);
			publicar_evento(mi_id, evento);
			printf("[Engine] \033[0;31mOrden ABRIR rechazada: estación AVERIADA (sin Monitor).\033[0m\n");
		}
		else
		{
			regando = 1;
			snprintf(operario_riego, sizeof(operario_riego), "%s", campos[2]);
			duracion_riego = atoi(campos[3]);
			if (duracion_riego <= 0) duracion_riego = DURACION_POR_DEFECTO;
			inicio_riego = time(NULL);
			ultimo_tick = inicio_riego;
			volumen_riego = 0.0;

			snprintf(evento, sizeof(evento), "INICIO#%s#%s", mi_id, operario_riego);
			publicar_evento(mi_id, evento);
			printf("[Engine] \033[0;32mElectroválvula ABIERTA. Riego para el operario %s durante %d s\033[0m\n", operario_riego, duracion_riego);
		}
	}
	else if (strcmp(campos[0], "CERRAR") == 0)
	{
		if (regando) terminar_riego(mi_id, "ORDEN_CENTRAL");
	}
}

int main(int argc, char *argv[])
{
	char *ip_broker, *puerto_broker;
	char mi_id[64];
	char grupo[64];
	pthread_t hilo_teclado, hilo_monitor;

	if (argc != 5)
	{
		fprintf(stderr, "Error. Faltan argumentos\r\n");
		fprintf(stderr, "Sintaxis: %s <IP_Broker> <Puerto_Broker> <IP_Monitor> <Puerto_Monitor>\n\r", argv[0]);
		fprintf(stderr, "Ejemplo : %s 127.0.0.1 9092 127.0.0.1 5000\n\r", argv[0]);
		return 1;
	}

	ip_broker = argv[1];
	puerto_broker = argv[2];
	ip_monitor = argv[3];
	puerto_monitor = argv[4];

	setvbuf(stdout, NULL, _IOLBF, 0); /* salida por líneas: los logs salen al momento también bajo Docker */
	signal(SIGPIPE, SIG_IGN);
	srand(time(NULL) ^ getpid());

	/* El Monitor se atiende desde el principio, aunque Kafka tarde en responder */
	pthread_create(&hilo_teclado, NULL, leer_teclado, NULL);
	pthread_create(&hilo_monitor, NULL, atender_monitor, NULL);

	/* Kafka: un productor (eventos de riego) y un consumidor (órdenes de CENTRAL) */
	productor = kafka_crear_productor(ip_broker, puerto_broker);

	/*
	 * Grupo propio en cada ejecución (con la hora): así, al reiniciar el Engine no se le entregan
	 * órdenes antiguas que se quedaron en Kafka mientras estaba apagado.
	 */
	snprintf(grupo, sizeof(grupo), "wm_engine_%ld_%d", (long)time(NULL), (int)getpid());
	const char *topics[] = {TOPIC_ORDENES};
	rd_kafka_t *consumidor = kafka_crear_consumidor(ip_broker, puerto_broker, grupo, topics, 1);
	if (!productor || !consumidor)
	{
		fprintf(stderr, "[Engine] No se pudo conectar con Kafka (%s:%s)\n", ip_broker, puerto_broker);
		return 1;
	}
	printf("[Engine] Conectado a Kafka (%s:%s). Esperando órdenes de CENTRAL...\n", ip_broker, puerto_broker);

	/* Bucle principal */
	while (1)
	{
		rd_kafka_message_t *m = rd_kafka_consumer_poll(consumidor, 200);
		obtener_id(mi_id, sizeof(mi_id));

		if (m)
		{
			/* Sin ID no sabemos si la orden es para nosotros (el Monitor aún no nos ha autenticado) */
			/* La clave del mensaje Kafka dice para qué estación es; solo desciframos las nuestras */
			if (!m->err && mi_id[0] != '\0' && m->key && m->key_len == strlen(mi_id) &&
			    memcmp(m->key, mi_id, m->key_len) == 0)
				procesar_orden((const char *)m->payload, m->len, mi_id);
			rd_kafka_message_destroy(m);
		}
		rd_kafka_poll(productor, 0);

		/* Si nos quitan la clave mientras regamos, se cierra la electroválvula */
		char clave_actual[WM_TAM_HEX];
		obtener_clave(clave_actual, sizeof(clave_actual));
		if (regando && !clave_actual[0])
		{
			regando = 0;
			printf("[Engine] \033[0;31mClave revocada durante el riego: electroválvula CERRADA.\033[0m\n");
		}

		/* Opciones del menú de la estación */
		if (pedir_riego_manual)
		{
			pedir_riego_manual = 0;
			if (mi_id[0] == '\0')
			{
				printf("[Engine] Aún no tengo ID (el Monitor no se ha conectado).\n");
			}
			else if (!clave_actual[0])
			{
				printf("[Engine] Estación no autenticada: sin clave no se admiten riegos.\n");
			}
			else if (!monitor_ok)
			{
				printf("[Engine] \033[0;31mESTACIÓN AVERIADA: sin Monitor no se admiten riegos, ni siquiera manuales.\033[0m\n");
			}
			else
			{
				/* Riego manual: pasa por CENTRAL igual que el de un operario (operario "LOCAL") */
				char peticion[256];
				snprintf(peticion, sizeof(peticion), "PETICION#LOCAL#%s#%d", mi_id, DURACION_POR_DEFECTO);
				publicar_evento(mi_id, peticion); /* cifrada, como todo lo que sale de la estación */
				printf("[Engine] Riego manual solicitado a CENTRAL (%d s)...\n", DURACION_POR_DEFECTO);
			}
		}
		if (pedir_fin_manual)
		{
			pedir_fin_manual = 0;
			if (regando) terminar_riego(mi_id, "MANUAL");
			else printf("[Engine] No hay ningún riego en curso.\n");
		}

		/* Riego en curso */
		if (regando)
		{
			if (estado_salud == 0)
			{
				/* Avería durante el riego: se corta inmediatamente */
				printf("[Engine] \033[0;31m¡Fuga durante el riego! Se corta el suministro.\033[0m\n");
				terminar_riego(mi_id, "FUGA");
			}
			else if (time(NULL) != ultimo_tick)
			{
				/* Un mensaje por segundo con el caudal (L/min) y el volumen acumulado (L) */
				char evento[256];
				double caudal = 8.0 + (rand() % 70) / 10.0; /* entre 8.0 y 14.9 L/min */

				ultimo_tick = time(NULL);
				volumen_riego += caudal / 60.0;
				snprintf(evento, sizeof(evento), "RIEGO#%s#%s#%.1f#%.2f", mi_id, operario_riego, caudal, volumen_riego);
				publicar_evento(mi_id, evento);
				printf("[Engine] Regando: caudal %.1f L/min, volumen %.2f L\n", caudal, volumen_riego);

				if (time(NULL) - inicio_riego >= duracion_riego)
					terminar_riego(mi_id, "TIEMPO");
			}
		}
	}

	return 0;
}
