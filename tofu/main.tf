terraform {
  required_providers {
    helm = {
      source  = "hashicorp/helm"
      version = "~> 2.17"
    }
  }
}

variable "kube_context" {
  type        = string
  default     = "minikube" # minikube names its kubectl context "minikube" by default
  description = "kubectl context to deploy to"
}

provider "helm" {
  kubernetes {
    config_path    = "~/.kube/config"
    config_context = var.kube_context
  }
}

locals {
  # Public CA certificate of the local lakehouse CA, written by platform/install-stage3.ps1.
  # Argo CD needs it to trust Keycloak's HTTPS certificate. It is a certificate, not a secret.
  ca_pem = trimspace(file("${path.module}/../platform/.local/platform-ca.crt"))

  oidc_config = join("\n", concat([
    "name: Lakehouse SSO",
    "issuer: https://keycloak.lakehouse.localtest.me:8443/realms/lakehouse",
    "clientID: argocd",
    # Client secret lives in a Kubernetes Secret "argocd-oidc" (label app.kubernetes.io/part-of: argocd),
    # created by platform/install-stage3.ps1. Never in Git.
    "clientSecret: $argocd-oidc:clientSecret",
    "requestedScopes: [openid, profile, email]",
    # Logout also ends the Keycloak SSO session; {{token}} and {{logoutRedirectURL}} are filled in by Argo CD.
    "logoutURL: https://keycloak.lakehouse.localtest.me:8443/realms/lakehouse/protocol/openid-connect/logout?id_token_hint={{token}}&post_logout_redirect_uri={{logoutRedirectURL}}",
    "rootCA: |",
  ], [for l in split("\n", local.ca_pem) : "  ${l}"]))
}

resource "helm_release" "argocd" {
  name             = "argocd"
  repository       = "https://argoproj.github.io/argo-helm"
  chart            = "argo-cd"
  namespace        = "argocd"
  create_namespace = true
  timeout          = 600

  values = [yamlencode({
    configs = {
      params = {
        # TLS is terminated at the Envoy Gateway; Argo CD must serve plain HTTP behind it.
        "server.insecure" = true
      }
      cm = {
        url           = "https://argocd.lakehouse.localtest.me:8443"
        "oidc.config" = local.oidc_config
      }
      rbac = {
        # Only the Keycloak group "admin" gets Argo CD rights. Everyone else can sign in but sees nothing.
        "policy.default" = ""
        "policy.csv"     = "g, admin, role:admin\n"
        scopes           = "[groups]"
      }
    }
  })]
}
