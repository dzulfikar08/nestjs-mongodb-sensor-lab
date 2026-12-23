#!/bin/sh
# Makes the Kafka path's TLS certificates and passwords (k8s/overlays/kafka, README
# "Kafka and Flink") and seals them for the cluster's Sealed Secrets controller, so only
# ciphertext is committed. Run it again to replace all of them (a new CA too: nothing
# keeps the old CA's key), then `skaffold run -p kafka` and restart the pods.
#
#   scripts/k8s-kafka-secrets.sh        (CONTEXT=kiri by default)
#
# Writes, in k8s/overlays/kafka:
#   ca.crt                      the lab CA's certificate (public; the kafka-ca ConfigMap)
#   kafka-tls.sealed.yaml       broker.pem: the brokers' key and certificate, also their
#                               client certificate between brokers (CN kafka-broker)
#   kafka-admin-tls.sealed.yaml admin.pem: the admin client (CN kafka-admin), for the
#                               setup Job and scripts/kafka-chaos.ts
#   kafka-users.sealed.yaml     a SCRAM password per client: bridge, ingest, flink,
#                               exporter, registry (the schema registry's own)
#   mosquitto-tls.sealed.yaml   tls.crt, tls.key: Mosquitto's certificate
#   mosquitto-users.sealed.yaml passwd (user:password lines, hashed when Mosquitto
#                               starts), and gateway and bridge on their own
#   schema-registry-tls.sealed.yaml   tls.crt, tls.key: the schema registry's certificate
#   schema-registry-users.sealed.yaml ingest, flink: their passwords for the registry
#   schema-registry-auth.sealed.yaml  users.json: the same users with only the hashes
#                               (Karapace's PBKDF2-SHA512), for the registry itself
set -eu
CONTEXT=${CONTEXT:-kiri}
NS=sensorgrid-kafka
out=$(cd "$(dirname "$0")/../k8s/overlays/kafka" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cd "$tmp"

openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.crt -days 3650 \
  -subj '/CN=sensorgrid-kafka lab CA' 2>/dev/null

# cert NAME CN EXTENDED_KEY_USAGE [SUBJECT_ALT_NAMES]: NAME.crt, and NAME.key in PKCS#8
# (what Kafka's PEM key store reads).
cert() {
  openssl req -newkey rsa:2048 -nodes -keyout "$1.rsa" -out "$1.csr" -subj "/CN=$2" 2>/dev/null
  {
    echo 'basicConstraints=CA:FALSE'
    echo 'keyUsage=digitalSignature,keyEncipherment'
    echo "extendedKeyUsage=$3"
    if [ -n "${4:-}" ]; then echo "subjectAltName=$4"; fi
  } >"$1.ext"
  openssl x509 -req -in "$1.csr" -CA ca.crt -CAkey ca.key -CAcreateserial -days 825 \
    -extfile "$1.ext" -out "$1.crt" 2>/dev/null
  openssl pkcs8 -topk8 -nocrypt -in "$1.rsa" -out "$1.key"
}
hosts='DNS:kafka,DNS:kafka-0.kafka,DNS:kafka-1.kafka,DNS:kafka-2.kafka'
svc="kafka.$NS.svc.cluster.local"
cert broker kafka-broker serverAuth,clientAuth \
  "$hosts,DNS:$svc,DNS:kafka-0.$svc,DNS:kafka-1.$svc,DNS:kafka-2.$svc"
cert admin kafka-admin clientAuth
# localhost: the simulator reaches it through `kubectl port-forward`.
cert mosquitto mosquitto serverAuth \
  "DNS:mosquitto,DNS:mosquitto.$NS.svc.cluster.local,DNS:localhost,IP:127.0.0.1"
cert schema-registry schema-registry serverAuth \
  "DNS:schema-registry,DNS:schema-registry.$NS.svc.cluster.local,DNS:localhost,IP:127.0.0.1"
cat broker.key broker.crt >broker.pem
cat admin.key admin.crt >admin.pem

pw() { openssl rand -hex 24; }
# No trailing newline: the Secret value is the password as is (Go clients reject a newline).
for u in bridge ingest flink exporter registry; do printf %s "$(pw)" >"kafka-$u"; done
for u in ingest flink; do printf %s "$(pw)" >"registry-$u"; done
# Karapace's user file: pbkdf2_hmac(sha512, password, salt, 5000), base64
# (karapace.core.auth.hash_password; what its karapace_mkpasswd prints).
python3 - <<'PY'
import base64, hashlib, json, secrets
users = []
for name in ("ingest", "flink"):
    password = open(f"registry-{name}").read()
    salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac("sha512", password.encode(), salt.encode(), 5000)
    users.append({"username": name, "algorithm": "sha512", "salt": salt,
                  "password_hash": base64.b64encode(digest).decode()})
json.dump({"users": users}, open("users.json", "w"))
PY
gateway=$(pw)
bridge=$(pw)
printf 'gateway:%s\nbridge:%s\n' "$gateway" "$bridge" >passwd

seal() {
  name=$1
  shift
  kubectl --context "$CONTEXT" -n "$NS" create secret generic "$name" "$@" \
    --dry-run=client -o yaml |
    kubeseal --context "$CONTEXT" --controller-namespace kube-system \
      --controller-name sealed-secrets-controller --format yaml >"$out/$name.sealed.yaml"
  echo "wrote $name.sealed.yaml"
}
seal kafka-tls --from-file=broker.pem
seal kafka-admin-tls --from-file=admin.pem
seal kafka-users --from-file=bridge=kafka-bridge --from-file=ingest=kafka-ingest \
  --from-file=flink=kafka-flink --from-file=exporter=kafka-exporter \
  --from-file=registry=kafka-registry
seal mosquitto-tls --from-file=tls.crt=mosquitto.crt --from-file=tls.key=mosquitto.key
seal mosquitto-users --from-file=passwd --from-literal=gateway="$gateway" \
  --from-literal=bridge="$bridge"
seal schema-registry-tls --from-file=tls.crt=schema-registry.crt \
  --from-file=tls.key=schema-registry.key
seal schema-registry-users --from-file=ingest=registry-ingest --from-file=flink=registry-flink
seal schema-registry-auth --from-file=users.json
cp ca.crt "$out/ca.crt"
echo "wrote ca.crt"
