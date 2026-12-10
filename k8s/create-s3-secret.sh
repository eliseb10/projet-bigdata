#!/usr/bin/env bash
# Crée (ou met à jour) le Secret s3-credentials utilisé par k8s/job-ingest.yaml.
# À lancer depuis le terminal du service vscode-pyspark : les clés STS du profil AWS `default`
# sont copiées dans le Secret sans jamais être affichées. À relancer quand elles expirent (12 h).
set -euo pipefail

: "${AWS_S3_ENDPOINT:?Lancer depuis un service Onyxia (AWS_S3_ENDPOINT absent)}"
eval "$(aws configure export-credentials --profile default --format env)"

env_file="$(mktemp)"
trap 'rm -f "$env_file"' EXIT
chmod 600 "$env_file"
cat > "$env_file" <<EOF
AWS_ACCESS_KEY_ID=${AWS_ACCESS_KEY_ID}
AWS_SECRET_ACCESS_KEY=${AWS_SECRET_ACCESS_KEY}
AWS_SESSION_TOKEN=${AWS_SESSION_TOKEN}
AWS_DEFAULT_REGION=${AWS_DEFAULT_REGION:-us-east-1}
AWS_S3_ENDPOINT=${AWS_S3_ENDPOINT}
EOF

kubectl create secret generic s3-credentials --from-env-file="$env_file" \
    --dry-run=client -o yaml | kubectl apply -f -
kubectl get secret s3-credentials
