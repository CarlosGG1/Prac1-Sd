/*
 * wm_crypto.h - Cifrado simétrico AES-256-GCM (librería OpenSSL).
 * Lo usan CENTRAL, el Monitor y el Engine.
 *
 * Formato de un mensaje cifrado (todo en Base64 para que viaje como texto):
 *      Base64( IV [12 bytes] | texto cifrado [N bytes] | ETIQUETA [16 bytes] )
 *
 * IV       : número aleatorio distinto en cada mensaje. No es secreto. Hace que el mismo
 *            texto cifrado dos veces dé resultados distintos.
 * ETIQUETA : "firma" que calcula GCM. Si alguien cambia un solo bit, o usa otra clave,
 *            el descifrado FALLA (integridad y autenticidad).
 * AAD      : texto que NO se cifra ni se envía, pero entra en el cálculo de la etiqueta.
 *            Aquí es "CANAL|ID_WS": un mensaje copiado a otro canal o a otra estación no vale.
 */
#ifndef WM_CRYPTO_H
#define WM_CRYPTO_H

#include <stdio.h>
#include <string.h>
#include <openssl/evp.h>
#include <openssl/rand.h>

#define WM_TAM_CLAVE    32                     /* 256 bits */
#define WM_TAM_HEX      (2 * WM_TAM_CLAVE + 1) /* la clave escrita en hexadecimal + '\0' */
#define WM_TAM_IV       12
#define WM_TAM_ETIQUETA 16
#define WM_MAX_CLARO    600                    /* longitud máxima de un mensaje sin cifrar */
#define WM_MAX_CIFRADO  900                    /* lo que ocupa como mucho ya cifrado en Base64 */

/* Bytes -> texto hexadecimal */
__attribute__((unused)) static void wm_bin_a_hex(const unsigned char *bin, int n, char *hex)
{
    int i;
    for (i = 0; i < n; i++) sprintf(hex + 2 * i, "%02x", bin[i]);
    hex[2 * n] = '\0';
}

/* Clave en hexadecimal (64 caracteres) -> 32 bytes. Devuelve 0 si es válida. */
__attribute__((unused)) static int wm_hex_a_clave(const char *hex, unsigned char clave[WM_TAM_CLAVE])
{
    int i;
    unsigned int byte;
    if (!hex || strlen(hex) != 2 * WM_TAM_CLAVE) return -1;
    for (i = 0; i < WM_TAM_CLAVE; i++)
    {
        if (sscanf(hex + 2 * i, "%2x", &byte) != 1) return -1;
        clave[i] = (unsigned char)byte;
    }
    return 0;
}

/* Genera una clave nueva con el generador aleatorio criptográfico de OpenSSL (NO rand()). */
__attribute__((unused)) static int wm_generar_clave_hex(char hex[WM_TAM_HEX])
{
    unsigned char clave[WM_TAM_CLAVE];
    if (RAND_bytes(clave, sizeof(clave)) != 1) return -1;
    wm_bin_a_hex(clave, sizeof(clave), hex);
    return 0;
}

/* Cifra 'claro' y deja el resultado en Base64 en 'salida'. Devuelve 0 si va bien. */
__attribute__((unused)) static int wm_cifrar(const char *clave_hex, const char *aad, const char *claro,
                                             char *salida, int tam_salida)
{
    unsigned char clave[WM_TAM_CLAVE];
    unsigned char paquete[WM_TAM_IV + WM_MAX_CLARO + WM_TAM_ETIQUETA];
    int n_claro = (int)strlen(claro), n = 0, n_final = 0, total, ok;
    EVP_CIPHER_CTX *ctx;

    if (wm_hex_a_clave(clave_hex, clave) != 0 || n_claro > WM_MAX_CLARO) return -1;
    if (RAND_bytes(paquete, WM_TAM_IV) != 1) return -1;           /* 1. IV nuevo */
    if (!(ctx = EVP_CIPHER_CTX_new())) return -1;

    ok = EVP_EncryptInit_ex(ctx, EVP_aes_256_gcm(), NULL, clave, paquete) == 1 /* 2. algoritmo, clave, IV */
      && EVP_EncryptUpdate(ctx, NULL, &n, (const unsigned char *)aad, (int)strlen(aad)) == 1 /* 3. AAD */
      && EVP_EncryptUpdate(ctx, paquete + WM_TAM_IV, &n, (const unsigned char *)claro, n_claro) == 1 /* 4. cifrar */
      && EVP_EncryptFinal_ex(ctx, paquete + WM_TAM_IV + n, &n_final) == 1
      && EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_GET_TAG, WM_TAM_ETIQUETA,
                             paquete + WM_TAM_IV + n + n_final) == 1;            /* 5. etiqueta */
    EVP_CIPHER_CTX_free(ctx);
    if (!ok) return -1;

    total = WM_TAM_IV + n + n_final + WM_TAM_ETIQUETA;
    if (tam_salida < 4 * ((total + 2) / 3) + 1) return -1;
    EVP_EncodeBlock((unsigned char *)salida, paquete, total);                    /* 6. a Base64 */
    return 0;
}

/* Descifra. Devuelve 0 solo si la clave, el AAD y el contenido son auténticos. */
__attribute__((unused)) static int wm_descifrar(const char *clave_hex, const char *aad, const char *cifrado,
                                                char *claro, int tam_claro)
{
    unsigned char clave[WM_TAM_CLAVE];
    unsigned char paquete[WM_MAX_CIFRADO], texto[WM_MAX_CIFRADO];
    int largo = (int)strlen(cifrado), total, n_datos, n = 0, n_final = 0, ok;
    EVP_CIPHER_CTX *ctx;

    if (wm_hex_a_clave(clave_hex, clave) != 0) return -1;
    if (largo < 4 || largo % 4 != 0 || largo >= WM_MAX_CIFRADO) return -1;
    total = EVP_DecodeBlock(paquete, (const unsigned char *)cifrado, largo);
    if (total < 0) return -1;
    if (cifrado[largo - 1] == '=') total--;   /* EVP_DecodeBlock no descuenta el relleno */
    if (cifrado[largo - 2] == '=') total--;

    n_datos = total - WM_TAM_IV - WM_TAM_ETIQUETA;
    if (n_datos < 0 || n_datos >= tam_claro) return -1;
    if (!(ctx = EVP_CIPHER_CTX_new())) return -1;

    ok = EVP_DecryptInit_ex(ctx, EVP_aes_256_gcm(), NULL, clave, paquete) == 1
      && EVP_DecryptUpdate(ctx, NULL, &n, (const unsigned char *)aad, (int)strlen(aad)) == 1
      && EVP_DecryptUpdate(ctx, texto, &n, paquete + WM_TAM_IV, n_datos) == 1
      && EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_TAG, WM_TAM_ETIQUETA,
                             paquete + WM_TAM_IV + n_datos) == 1
      && EVP_DecryptFinal_ex(ctx, texto + n, &n_final) == 1;  /* aquí se comprueba la etiqueta */
    EVP_CIPHER_CTX_free(ctx);
    if (!ok) return -1;

    memcpy(claro, texto, n + n_final);
    claro[n + n_final] = '\0';
    return 0;
}

#endif
