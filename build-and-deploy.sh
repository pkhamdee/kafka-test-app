#!/bin/bash
#===============================================================================
# build-and-deploy.sh
# Build Docker image and deploy Kafka Test App to Kubernetes
#===============================================================================

set -euo pipefail

IMAGE="pkhamdee/kafka-test-app"
TAG="latest"

GREEN='\033[0;32m'
NC='\033[0m'
info() { echo -e "${GREEN}[INFO]${NC} $*"; }

#===============================================================================
# Step 1: Build Docker image
#===============================================================================
info "Building Docker image ${IMAGE}:${TAG}..."
docker build -t ${IMAGE}:${TAG} .

#===============================================================================
# Step 2: Push to Docker Hub
#===============================================================================
info "Pushing image to Docker Hub..."
docker push ${IMAGE}:${TAG}

#===============================================================================
# Step 3: Deploy to Kubernetes
#===============================================================================
info "Deploying to Kubernetes..."
kubectl apply -f k8s-deployment.yaml

info "Waiting for deployment to be ready..."
kubectl rollout status deployment/kafka-test-app -n kafka --timeout=120s

#===============================================================================
# Step 4: Get access URL
#===============================================================================
info "============================================"
info "Kafka Test App Deployed!"
info "============================================"
echo ""
kubectl get svc kafka-test-app -n kafka
echo ""
info "Access the app at: http://<EXTERNAL-IP>"
echo ""
info "Check pods:"
echo "  kubectl get pods -n kafka -l app=kafka-test-app"
echo "  kubectl logs -n kafka -l app=kafka-test-app -f"
