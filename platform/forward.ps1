# Reach the gateway from your laptop WITHOUT admin rights (kubectl port-forward, ports > 1024).
# Leave this window open. It re-connects if the Envoy pod restarts. Stop with Ctrl-C.
#   https://grafana.lakehouse.localtest.me:8443   (and airflow / argocd / trino / keycloak / portal)
# *.localtest.me is public DNS that always answers 127.0.0.1, so no hosts-file edit is needed.
$sel = 'gateway.envoyproxy.io/owning-gateway-name=lakehouse,gateway.envoyproxy.io/owning-gateway-namespace=platform'
while ($true) {
  $svc = kubectl get svc -n envoy-gateway-system -l $sel -o jsonpath='{.items[0].metadata.name}'
  if (-not $svc) { Write-Host 'Envoy service not found yet, retrying...'; Start-Sleep 5; continue }
  Write-Host "Forwarding svc/$svc  ->  https://*.lakehouse.localtest.me:8443  (http :8080 redirects to https)"
  kubectl port-forward -n envoy-gateway-system "svc/$svc" 8443:8443 8080:8080
  Start-Sleep 3
}
