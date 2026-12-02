#!/bin/bash
# Crea el certificado autofirmado del servidor de la nube (lo usan WM_Registry y API_Central).
# Uso: bash certs/generar_certificados.sh <IP_publica_del_servidor>
#   servidor.crt -> certificado (público): se copia a los PCs del laboratorio
#   servidor.key -> clave privada: SOLO en el servidor, nunca a GitHub
set -e
[ -n "$1" ] || { echo "Uso: $0 <IP_del_servidor>"; exit 1; }
cd "$(dirname "$0")"
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
  -keyout servidor.key -out servidor.crt \
  -subj "/CN=WaterManagement" \
  -addext "subjectAltName=IP:$1,IP:127.0.0.1"
chmod 600 servidor.key
chmod 644 servidor.crt
echo "Certificado creado para la IP $1 (certs/servidor.crt)"
