# Stage 2: Keycloak. Normal PowerShell, repo root: .\platform\install-stage2.ps1   (UNTESTED until you run it)
# Needs Stage 1 (gateway + CA) already working. No admin rights needed.
$ErrorActionPreference = 'Stop'
$here = $PSScriptRoot

function New-Hex([int]$bytes = 24) {
  $b = New-Object byte[] $bytes
  $rng = [Security.Cryptography.RandomNumberGenerator]::Create(); $rng.GetBytes($b); $rng.Dispose()
  -join ($b | ForEach-Object { $_.ToString('x2') })
}

kubectl apply -f "$here\40-keycloak.yaml" --dry-run=client -o name | Out-Null   # fail early on YAML errors
kubectl create namespace identity --dry-run=client -o yaml | kubectl apply -f -

# Secrets: created ONLY if missing, so re-running never changes passwords. Never written to Git.
$local = "$here\.local"; New-Item -ItemType Directory -Force $local | Out-Null
$creds = "$local\credentials.txt"
$existing = kubectl get secret keycloak-admin -n identity -o name --ignore-not-found
if (-not $existing) {
  $adminPw = New-Hex
  kubectl create secret generic keycloak-admin -n identity `
    --from-literal=KC_BOOTSTRAP_ADMIN_USERNAME=kcadmin --from-literal="KC_BOOTSTRAP_ADMIN_PASSWORD=$adminPw"
  kubectl create secret generic keycloak-db -n identity --from-literal="POSTGRES_PASSWORD=$(New-Hex)"
  $pw = @{ ADMIN = New-Hex 16; ENGINEER = New-Hex 16; ANALYST = New-Hex 16; VIEWER = New-Hex 16 }
  kubectl create secret generic keycloak-realm-secrets -n identity `
    --from-literal="PW_ADMIN=$($pw.ADMIN)" --from-literal="PW_ENGINEER=$($pw.ENGINEER)" `
    --from-literal="PW_ANALYST=$($pw.ANALYST)" --from-literal="PW_VIEWER=$($pw.VIEWER)" `
    --from-literal="SECRET_ARGOCD=$(New-Hex)" --from-literal="SECRET_GRAFANA=$(New-Hex)" `
    --from-literal="SECRET_AIRFLOW=$(New-Hex)" --from-literal="SECRET_TRINO=$(New-Hex)" `
    --from-literal="SECRET_PORTAL=$(New-Hex)"
@"
LOCAL FILE - git-ignored. Do not share.
Keycloak admin console (master realm): https://keycloak.lakehouse.localtest.me:8443/admin
  kcadmin / $adminPw
Test users (realm 'lakehouse', login at https://keycloak.lakehouse.localtest.me:8443/realms/lakehouse/account):
  test-admin    / $($pw.ADMIN)     (group admin)
  test-engineer / $($pw.ENGINEER)  (group data-engineer)
  test-analyst  / $($pw.ANALYST)   (group analyst)
  test-viewer   / $($pw.VIEWER)    (group viewer)
"@ | Set-Content -Encoding utf8 $creds
  Write-Host "Secrets created. Logins saved to $creds"
} else { Write-Host 'Secrets already exist, keeping them.' }

# Realm file -> ConfigMap (Keycloak imports it only when the realm does not exist yet)
kubectl create configmap keycloak-realm -n identity --from-file="realm-lakehouse.json=$here\keycloak\realm-lakehouse.json" --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f "$here\40-keycloak.yaml"
kubectl rollout status statefulset/keycloak-db -n identity --timeout=180s
kubectl rollout status deploy/keycloak -n identity --timeout=420s
Write-Host 'Keycloak is up. Logins: platform\.local\credentials.txt'
