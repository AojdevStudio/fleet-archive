#!/bin/sh
# Issue one disposable identity locally. Only ca.pem travels to the peer.
set -eu
umask 077
[ "$#" -eq 3 ] || { echo "usage: $0 server|client DNS-name NEW-directory" >&2; exit 2; }
case "$1" in server|client) ;; *) exit 2 ;; esac
case "$2" in ''|*[!a-zA-Z0-9.-]*) exit 2 ;; esac
mkdir -- "$3"
cd -- "$3"
trap 'rm -f ca.key request.csr extensions.cnf' EXIT
cat > extensions.cnf <<CONF
[req]
distinguished_name = dn
[dn]
[root]
basicConstraints = critical,CA:TRUE,pathlen:0
keyUsage = critical,keyCertSign
[leaf]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature
extendedKeyUsage = ${1}Auth
subjectAltName = DNS:$2
CONF
openssl ecparam -name prime256v1 -genkey -noout -out ca.key
openssl req -new -x509 -sha256 -key ca.key -days 1 -subj "/CN=$1 test issuer" \
  -config extensions.cnf -extensions root -out ca.pem
openssl ecparam -name prime256v1 -genkey -noout -out key.pem
openssl req -new -key key.pem -subj "/CN=$1" -config extensions.cnf -out request.csr
openssl x509 -req -sha256 -in request.csr -CA ca.pem -CAkey ca.key -set_serial 1 \
  -days 1 -extfile extensions.cnf -extensions leaf -out cert.pem
