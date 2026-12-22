# Creates the base services + secrets Airflow and Trino need (platform-db, SeaweedFS, S3 + DB + Airflow secrets).
# Idempotent: existing secrets are kept. Normal PowerShell, repo root: .\platform\bootstrap-base.ps1
# UNTESTED until you run it. Lab-grade random values; nothing is written to Git.
# Optional: $env:GITHUB_TOKEN = '<read-only token>' before running, if the GitHub repo is private (Airflow git-sync).
$ErrorActionPreference = 'Stop'
$k8s = "$PSScriptRoot\..\k8s"
function New-Hex([int]$bytes = 16) {
  $b = New-Object byte[] $bytes
  $rng = [Security.Cryptography.RandomNumberGenerator]::Create(); $rng.GetBytes($b); $rng.Dispose()
  -join ($b | ForEach-Object { $_.ToString('x2') })
}
function Test-Secret($ns, $name) { [bool](kubectl get secret $name -n $ns -o name --ignore-not-found) }

kubectl apply -f "$k8s\00-namespaces.yaml"

if (-not (Test-Secret 'lakehouse' 's3-credentials')) {
  $ak = New-Hex 8; $sk = New-Hex 24
  foreach ($ns in 'lakehouse', 'processing', 'serving') {
    kubectl create secret generic s3-credentials -n $ns --from-literal="AWS_ACCESS_KEY_ID=$ak" --from-literal="AWS_SECRET_ACCESS_KEY=$sk"
  }
}
if (-not (Test-Secret 'lakehouse' 'platform-db')) {
  $pgPw = New-Hex 24
  foreach ($ns in 'lakehouse', 'processing', 'serving') {
    kubectl create secret generic platform-db -n $ns --from-literal=PG_USER=platform --from-literal="PG_PASSWORD=$pgPw"
  }
}
$pgUser = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String((kubectl get secret platform-db -n lakehouse -o jsonpath='{.data.PG_USER}')))
$pgPass = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String((kubectl get secret platform-db -n lakehouse -o jsonpath='{.data.PG_PASSWORD}')))

if (-not (Test-Secret 'orchestration' 'lh-airflow-metadata')) {
  kubectl create secret generic lh-airflow-metadata -n orchestration `
    --from-literal="connection=postgresql+psycopg2://${pgUser}:${pgPass}@platform-db.lakehouse.svc.cluster.local:5432/airflow?sslmode=disable"
}
if (-not (Test-Secret 'orchestration' 'lh-airflow-fernet')) {
  $b = New-Object byte[] 32; $rng = [Security.Cryptography.RandomNumberGenerator]::Create(); $rng.GetBytes($b); $rng.Dispose()
  kubectl create secret generic lh-airflow-fernet -n orchestration --from-literal="fernet-key=$([Convert]::ToBase64String($b).Replace('+','-').Replace('/','_'))"
}
if (-not (Test-Secret 'orchestration' 'lh-airflow-api-secret')) { kubectl create secret generic lh-airflow-api-secret -n orchestration --from-literal="api-secret-key=$(New-Hex 32)" }
if (-not (Test-Secret 'orchestration' 'lh-airflow-jwt'))        { kubectl create secret generic lh-airflow-jwt -n orchestration --from-literal="jwt-secret=$(New-Hex 32)" }
if (-not (Test-Secret 'orchestration' 'lh-airflow-git')) {
  if ($env:GITHUB_TOKEN) {
    kubectl create secret generic lh-airflow-git -n orchestration --from-literal=GITSYNC_USERNAME=maryam370 --from-literal="GITSYNC_PASSWORD=$env:GITHUB_TOKEN" `
      --from-literal=GIT_SYNC_USERNAME=maryam370 --from-literal="GIT_SYNC_PASSWORD=$env:GITHUB_TOKEN"
  } else {
    Write-Warning 'lh-airflow-git not created (no $env:GITHUB_TOKEN). Airflow git-sync will not start until it exists (even for a public repo, because values reference it).'
  }
}

kubectl apply -f "$k8s\11-platform-postgres.yaml"
kubectl apply -f "$k8s\12-seaweedfs.yaml"
kubectl apply -f "$k8s\40-airflow-rbac.yaml"
kubectl rollout status deploy/platform-db -n lakehouse --timeout=180s
kubectl rollout status deploy/seaweedfs -n lakehouse --timeout=180s
Write-Host 'Base services are up.'
