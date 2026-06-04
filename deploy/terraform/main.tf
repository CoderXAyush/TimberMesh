terraform {
  required_version = ">= 1.5.0"
  required_providers {
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 2.35"
    }
    helm = {
      source  = "hashicorp/helm"
      version = "~> 2.17"
    }
  }
}

variable "kubeconfig_path" {
  description = "Path to kubeconfig (Kind/Minikube local cluster)"
  type        = string
  default     = "~/.kube/config"
}

variable "namespace" {
  type    = string
  default = "timbermesh"
}

provider "kubernetes" {
  config_path = var.kubeconfig_path
}

resource "kubernetes_namespace" "timbermesh" {
  metadata {
    name = var.namespace
    labels = {
      "app.kubernetes.io/part-of" = "timbermesh"
    }
  }
}

# MinIO standalone for cold storage (local/dev). Replace with AWS S3 in production.
resource "helm_release" "minio" {
  name       = "timbermesh-minio"
  repository = "https://charts.min.io/"
  chart      = "minio"
  namespace  = kubernetes_namespace.timbermesh.metadata[0].name

  set {
    name  = "mode"
    value = "standalone"
  }
  set {
    name  = "rootUser"
    value = "timbermesh"
  }
  set {
    name  = "rootPassword"
    value = "timbermeshsecret"
  }
  set {
    name  = "buckets[0].name"
    value = "timbermesh-cold"
  }
  set {
    name  = "buckets[0].policy"
    value = "none"
  }
}

output "namespace" {
  value = kubernetes_namespace.timbermesh.metadata[0].name
}

output "minio_release" {
  value = helm_release.minio.name
}

output "next_steps" {
  value = <<-EOT
    1. kubectl apply -f deploy/k8s/namespace.yaml
    2. kubectl apply -f deploy/k8s/
    3. Build and load images: docker build + kind load docker-image
  EOT
}
