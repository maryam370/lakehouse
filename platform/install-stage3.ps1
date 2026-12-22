# Stage 3 (part 1): everything EXCEPT `tofu apply`. Normal PowerShell, repo root: .\platform\install-stage3.ps1
# UNTESTED until you run it. Needs Stages 1+2 working and Argo CD + Grafana deployed.
$ErrorActionPreference = 'Stop'
$here = $PSScriptRoot
function Get-SecretValue($ns, $name, $key) {
  $b64 = kubectl get secret $name -n $ns -o jsonpath="{.data.$key}"
  [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($b64))
}

# 1. Stable Envoy service name (lakehouse-gateway). EG replaces the old service; forward.ps1 reconnects by itself.
kubectl apply -f "$here\20-gateway.yaml"

# 2. Export the CA certificate (public) for Argo CD (via tofu) and Grafana (via ConfigMap)
New-Item -ItemType Directory -Force "$here\.local" | Out-Null
$ca = Get-SecretValue 'cert-manager' 'lakehouse-ca-secret' 'tls\.crt'
[IO.File]::WriteAllText("$here\.local\platform-ca.crt", $ca, (New-Object Text.UTF8Encoding $false))

# 3. CoreDNS: pods must resolve the Keycloak hostname to the in-cluster gateway (on your laptop it is 127.0.0.1)
$rewrite = '    rewrite name exact keycloak.lakehouse.localtest.me lakehouse-gateway.envoy-gateway-system.svc.cluster.local'
$core = (kubectl get configmap coredns -n kube-system -o json | ConvertFrom-Json).data.Corefile
if ($core -match 'keycloak\.lakehouse\.localtest\.me') {
  Write-Host 'CoreDNS rewrite already present.'
} else {
  $new = [regex]::Replace($core, '(?m)^(\s*)kubernetes ', ($rewrite + "`n") + '$1kubernetes ')
  if ($new -eq $core) { throw 'Could not find the "kubernetes" line in the CoreDNS Corefile; paste it to me.' }
  $patchFile = "$here\.local\coredns-patch.json"
  [IO.File]::WriteAllText($patchFile, (@{ data = @{ Corefile = $new } } | ConvertTo-Json -Compress), (New-Object Text.UTF8Encoding $false))
  kubectl patch configmap coredns -n kube-system --type merge --patch-file $patchFile
  kubectl rollout restart deploy/coredns -n kube-system
  kubectl rollout status deploy/coredns -n kube-system --timeout=120s
}

# 4. Client secrets: copy from Keycloak's secret into each tool's namespace (never printed, never in Git)
$argoSecret = Get-SecretValue 'identity' 'keycloak-realm-secrets' 'SECRET_ARGOCD'
kubectl create secret generic argocd-oidc -n argocd --from-literal="clientSecret=$argoSecret" --dry-run=client -o yaml | kubectl apply -f -
kubectl label secret argocd-oidc -n argocd app.kubernetes.io/part-of=argocd --overwrite

$grafSecret = Get-SecretValue 'identity' 'keycloak-realm-secrets' 'SECRET_GRAFANA'
kubectl create secret generic grafana-oidc -n serving --from-literal="clientSecret=$grafSecret" --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap lakehouse-ca -n serving --from-file="ca.crt=$here\.local\platform-ca.crt" --dry-run=client -o yaml | kubectl apply -f -

# 5. Grafana with SSO settings
kubectl apply -f "$here\..\k8s\50-grafana.yaml"
kubectl rollout status deploy/grafana -n serving --timeout=240s

Write-Host "`nNow run:  tofu -chdir=tofu apply     (adds Keycloak SSO + group rules to Argo CD)"
