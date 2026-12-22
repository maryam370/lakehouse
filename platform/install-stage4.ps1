# Stage 4 prerequisites for Airflow + Trino SSO. Normal PowerShell, repo root: .\platform\install-stage4.ps1
# UNTESTED until you run it. Needs Stages 1-3 working, forward.ps1 running, CA trusted.
# Does NOT deploy Airflow/Trino: that is done by Argo CD from helm_values/ after you push (see the instructions).
$ErrorActionPreference = 'Stop'
$here = $PSScriptRoot
. "$here\lib-keycloak.ps1"
function Get-SecretValue($ns, $name, $key) {
  [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String((kubectl get secret $name -n $ns -o jsonpath="{.data.$key}")))
}
function New-Hex([int]$bytes = 24) {
  $b = New-Object byte[] $bytes
  $rng = [Security.Cryptography.RandomNumberGenerator]::Create(); $rng.GetBytes($b); $rng.Dispose()
  -join ($b | ForEach-Object { $_.ToString('x2') })
}

# 1. CA certificate as ConfigMaps (public cert, not a secret) for the namespaces whose pods call Keycloak
$caFile = "$here\.local\platform-ca.crt"
if (-not (Test-Path $caFile)) { throw 'Run .\platform\install-stage3.ps1 first (it exports the CA).' }
foreach ($ns in 'orchestration', 'serving') {
  kubectl create namespace $ns --dry-run=client -o yaml | kubectl apply -f -
  kubectl create configmap lakehouse-ca -n $ns --from-file="ca.crt=$caFile" --dry-run=client -o yaml | kubectl apply -f -
}


# 1b. CoreDNS: let pods also resolve trino.lakehouse.localtest.me (the Trino CLI test runs inside the Trino pod)
$core = (kubectl get configmap coredns -n kube-system -o json | ConvertFrom-Json).data.Corefile
if ($core -notmatch 'trino\.lakehouse\.localtest\.me') {
  $new = [regex]::Replace($core, '(?m)^(\s*rewrite name exact keycloak\.lakehouse\.localtest\.me [^\r\n]+)',
    '$1' + "`n" + '    rewrite name exact trino.lakehouse.localtest.me lakehouse-gateway.envoy-gateway-system.svc.cluster.local')
  if ($new -eq $core) { throw 'Keycloak rewrite not found in CoreDNS; run install-stage3.ps1 first.' }
  $pf = "$here\.local\coredns-patch.json"
  [IO.File]::WriteAllText($pf, (@{ data = @{ Corefile = $new } } | ConvertTo-Json -Compress), (New-Object Text.UTF8Encoding $false))
  kubectl patch configmap coredns -n kube-system --type merge --patch-file $pf
  kubectl rollout restart deploy/coredns -n kube-system
  kubectl rollout status deploy/coredns -n kube-system --timeout=120s
}

# 2. Secrets (client secrets copied from Keycloak's secret; Trino's internal secret is new and random)
kubectl create secret generic lh-airflow-oidc -n orchestration `
  --from-literal="clientSecret=$(Get-SecretValue 'identity' 'keycloak-realm-secrets' 'SECRET_AIRFLOW')" --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic trino-oidc -n serving `
  --from-literal="clientSecret=$(Get-SecretValue 'identity' 'keycloak-realm-secrets' 'SECRET_TRINO')" --dry-run=client -o yaml | kubectl apply -f -
$has = kubectl get secret trino-internal -n serving -o name --ignore-not-found
if (-not $has) { kubectl create secret generic trino-internal -n serving --from-literal="sharedSecret=$(New-Hex 32)" }

# 3. Keycloak: make Trino accept the token (audience "trino"). Fresh realms get this from realm-lakehouse.json;
#    this adds it to the realm that is already running. Idempotent.
$h = Get-KcHeaders
$c = @(Invoke-RestMethod -Headers $h -Uri "$script:KcBase/admin/realms/lakehouse/clients?clientId=trino")[0]
$has = @($c.protocolMappers | Where-Object { $_.name -eq 'aud-trino' })
if (-not $has) {
  $m = @{ name = 'aud-trino'; protocol = 'openid-connect'; protocolMapper = 'oidc-audience-mapper'
          config = @{ 'included.client.audience' = 'trino'; 'access.token.claim' = 'true'; 'id.token.claim' = 'false'; 'introspection.token.claim' = 'true' } }
  Invoke-RestMethod -Method Post -Headers $h -ContentType 'application/json' `
    -Uri "$script:KcBase/admin/realms/lakehouse/clients/$($c.id)/protocol-mappers/models" -Body ($m | ConvertTo-Json -Depth 6) | Out-Null
  Write-Host 'Added audience mapper aud-trino to Keycloak client trino.'
} else { Write-Host 'Audience mapper already present.' }

# 4. Group file for Trino
& "$here\sync-trino-groups.ps1"

Write-Host "`nDone. Next: commit + push helm_values/ and argocd/apps.yaml, then kubectl apply -f argocd/apps.yaml (see instructions)."
