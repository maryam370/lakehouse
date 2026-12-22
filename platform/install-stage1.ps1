# Stage 1 install for Docker Desktop + minikube (Docker driver) on Windows. NO ADMIN RIGHTS NEEDED. UNTESTED until you run it.
# Run from the repo root in a normal PowerShell:   .\platform\install-stage1.ps1
#
# 0) Start the cluster once (not part of this script). Kubernetes v1.37.0 is minikube v1.39.0's default
#    and is inside Envoy Gateway v1.10's supported range 1.34-1.37; pinned so it cannot drift:
#      minikube start --driver=docker --cpus=4 --memory=8192 --kubernetes-version=v1.37.0
#      minikube addons enable metrics-server
#    Docker Desktop must be allowed >= 8 GB (memory= in %UserProfile%\.wslconfig, then `wsl --shutdown`).
# 1) Run this script (cert-manager, Envoy Gateway, issuers, Gateway, routes).
# 2) In a second normal PowerShell, leave open:   .\platform\forward.ps1
# 3) Trust the CA for your user only (no admin): see the certutil -user step in the Stage 1 instructions.
$ErrorActionPreference = 'Stop'
$here = $PSScriptRoot

helm upgrade --install cert-manager oci://quay.io/jetstack/charts/cert-manager `
  --version v1.22.0 -n cert-manager --create-namespace -f "$here\cert-manager-values.yaml" --wait
if ($LASTEXITCODE) { throw 'cert-manager install failed' }

helm upgrade --install eg oci://docker.io/envoyproxy/gateway-helm `
  --version v1.10.1 -n envoy-gateway-system --create-namespace -f "$here\envoy-gateway-values.yaml" --wait
if ($LASTEXITCODE) { throw 'envoy gateway install failed' }

kubectl apply -f "$here\10-issuers.yaml"
kubectl wait --for=condition=Ready certificate/lakehouse-ca -n cert-manager --timeout=120s
kubectl apply -f "$here\20-gateway.yaml"
# Namespaces must exist before their routes. (argocd is created by tofu, not here.)
kubectl apply -f "$here\..\k8s\00-namespaces.yaml"
kubectl apply -f "$here\30-routes.yaml"   # the argocd route errors until you run tofu; re-run this line afterwards
Write-Host "Done. Now run .\platform\forward.ps1 in a second PowerShell window."
