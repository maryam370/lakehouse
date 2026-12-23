# Stage 5a: portal. Normal PowerShell, repo root: .\platform\install-stage5.ps1   (UNTESTED until you run it)
# Needs Stages 1-2 (gateway, Keycloak). Run .\platform\keycloak-postimport.ps1 once first so Keycloak accepts the portal's logout return address.
$ErrorActionPreference = 'Stop'
$here = $PSScriptRoot
$b64 = kubectl get secret keycloak-realm-secrets -n identity -o jsonpath='{.data.SECRET_PORTAL}'
$secret = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($b64))
kubectl create secret generic portal-oidc -n platform --from-literal="client-secret=$secret" --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f "$here\60-portal.yaml"
kubectl rollout status deploy/portal -n platform --timeout=120s
Write-Host "`nSecurityPolicy status (Accepted must be True):"
kubectl get securitypolicy portal-oidc -n platform -o jsonpath='{.status.ancestors[0].conditions[*].type}{"="}{.status.ancestors[0].conditions[*].status}{"\n"}'
Write-Host 'Open https://portal.lakehouse.localtest.me:8443'
