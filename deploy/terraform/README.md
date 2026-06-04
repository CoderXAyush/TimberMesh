# TimberMesh Terraform (Phase 4)

Provisions a local Kubernetes namespace and MinIO cold-storage bucket via Helm.

## Prerequisites

- Terraform >= 1.5
- `kubectl` configured (Kind or Minikube)
- Helm 3

## Usage

```bash
cd deploy/terraform
terraform init
terraform apply
kubectl apply -f ../k8s/
```

For Kind:

```bash
kind create cluster --name timbermesh
terraform apply -var='kubeconfig_path=~/.kube/config'
```
