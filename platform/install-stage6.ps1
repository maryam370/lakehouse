# Stage 6a: Pipeline health dashboard (Grafana + Trino service account + read-only Airflow DB role).
# Normal PowerShell, repo root: .\platform\install-stage6.ps1   (UNTESTED until you run it)
# Needs: forward.ps1 running, CA trusted, Stages 1-4 working (Keycloak, Trino with groups, Airflow DB), platform-db up.
# Push helm_values/trino.yaml (rule for group pipeline-monitor) and let Argo CD sync BEFORE judging the dashboard.
$ErrorActionPreference = 'Stop'
$here = $PSScriptRoot
. "$here\lib-keycloak.ps1"
function Test-Secret($ns, $name) { [bool](kubectl get secret $name -n $ns -o name --ignore-not-found) }
function New-Hex([int]$bytes = 24) {
  $b = New-Object byte[] $bytes
  $rng = [Security.Cryptography.RandomNumberGenerator]::Create(); $rng.GetBytes($b); $rng.Dispose()
  -join ($b | ForEach-Object { $_.ToString('x2') })
}
function Get-SecretValue($ns, $name, $key) {
  [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String((kubectl get secret $name -n $ns -o jsonpath="{.data.$key}")))
}

# ---- 1. Keycloak: service-account client for Grafana -> Trino, in a group Trino has a rule for -------------
$h = Get-KcHeaders
$api = "$script:KcBase/admin/realms/lakehouse"
$grp = @(Invoke-RestMethod -Headers $h -Uri "$api/groups?search=pipeline-monitor") | Where-Object { $_.name -eq 'pipeline-monitor' } | Select-Object -First 1
if (-not $grp) {
  Invoke-RestMethod -Method Post -Headers $h -ContentType 'application/json' -Uri "$api/groups" -Body (@{ name = 'pipeline-monitor' } | ConvertTo-Json) | Out-Null
  $grp = @(Invoke-RestMethod -Headers $h -Uri "$api/groups?search=pipeline-monitor") | Where-Object { $_.name -eq 'pipeline-monitor' } | Select-Object -First 1
  Write-Host 'Created Keycloak group pipeline-monitor.'
}
$cl = @(Invoke-RestMethod -Headers $h -Uri "$api/clients?clientId=grafana-trino") | Select-Object -First 1
if (-not $cl) {
  if (Test-Secret 'serving' 'grafana-trino-oidc') { $csec = Get-SecretValue 'serving' 'grafana-trino-oidc' 'clientSecret' } else { $csec = New-Hex 24 }
  $body = @{
    clientId = 'grafana-trino'; name = 'Grafana to Trino (service account)'; enabled = $true
    publicClient = $false; secret = $csec; serviceAccountsEnabled = $true
    standardFlowEnabled = $false; directAccessGrantsEnabled = $false
    protocolMappers = @(@{ name = 'aud-trino'; protocol = 'openid-connect'; protocolMapper = 'oidc-audience-mapper'
      config = @{ 'included.client.audience' = 'trino'; 'access.token.claim' = 'true'; 'id.token.claim' = 'false'; 'introspection.token.claim' = 'true' } })
  }
  Invoke-RestMethod -Method Post -Headers $h -ContentType 'application/json' -Uri "$api/clients" -Body ($body | ConvertTo-Json -Depth 8) | Out-Null
  $cl = @(Invoke-RestMethod -Headers $h -Uri "$api/clients?clientId=grafana-trino") | Select-Object -First 1
  Write-Host 'Created Keycloak client grafana-trino.'
}
$sa = Invoke-RestMethod -Headers $h -Uri "$api/clients/$($cl.id)/service-account-user"
Invoke-RestMethod -Method Put -Headers $h -Uri "$api/users/$($sa.id)/groups/$($grp.id)" | Out-Null
Write-Host "Service account '$($sa.username)' is in group pipeline-monitor."
$secVal = (Invoke-RestMethod -Headers $h -Uri "$api/clients/$($cl.id)/client-secret").value
kubectl create secret generic grafana-trino-oidc -n serving --from-literal="clientSecret=$secVal" --dry-run=client -o yaml | kubectl apply -f -

# ---- 2. Trino group file now includes pipeline-monitor ---------------------------------------------------------
& "$here\sync-trino-groups.ps1"

# ---- 3. Read-only database role for the Airflow metadata DB ------------------------------------------------
$pgUser = Get-SecretValue 'lakehouse' 'platform-db' 'PG_USER'
if (-not (Test-Secret 'serving' 'grafana-airflow-db')) { kubectl create secret generic grafana-airflow-db -n serving --from-literal="password=$(New-Hex 24)" }
$ropw = Get-SecretValue 'serving' 'grafana-airflow-db' 'password'
$sql1 = @'
DO $$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana_ro') THEN CREATE ROLE grafana_ro LOGIN; END IF; END $$;
ALTER ROLE grafana_ro PASSWORD '__PW__';
GRANT CONNECT ON DATABASE airflow TO grafana_ro;
'@.Replace('__PW__', $ropw)
$sql2 = @'
GRANT USAGE ON SCHEMA public TO grafana_ro;
GRANT SELECT ON dag_run, task_instance, dag TO grafana_ro;
'@
($sql1 -replace "`r", '') | kubectl exec -i -n lakehouse deploy/platform-db -- psql -U $pgUser -d postgres -v ON_ERROR_STOP=1
($sql2 -replace "`r", '') | kubectl exec -i -n lakehouse deploy/platform-db -- psql -U $pgUser -d airflow -v ON_ERROR_STOP=1

# ---- 4. Grafana: provisioning + dashboard from the files in grafana/ ------------------------------------------
$g = "$here\..\grafana"
kubectl create configmap grafana-datasources -n serving --from-file="datasources.yaml=$g\provisioning\datasources.yaml" --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap grafana-dashboard-provider -n serving --from-file="dashboards.yaml=$g\provisioning\dashboards.yaml" --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap grafana-dashboards -n serving --from-file="pipeline-health.json=$g\dashboards\pipeline-health.json" --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f "$here\..\k8s\50-grafana.yaml"
kubectl rollout restart deploy/grafana -n serving
kubectl rollout status deploy/grafana -n serving --timeout=240s
Write-Host "`nOpen https://grafana.lakehouse.localtest.me:8443 -> Dashboards -> Lakehouse -> Pipeline health"
