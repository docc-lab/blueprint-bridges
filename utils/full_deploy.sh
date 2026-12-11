# Locations relative to this checkout; sibling repositories as utils/setup_environment.sh clones them.
BP_REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
SIBLINGS=$(dirname "$BP_REPO")
cd $SIBLINGS/opentelemetry-collector-contrib && ./build-and-push.sh 10.10.1.1:30000

source ~/.profile && source ~/.bashrc && cd $BP_REPO/examples/sockshop && rm -rf build && go run wiring/main.go -w docker -o build

cd $BP_REPO/examples/sockshop && cp build/.local.env build/docker/.env && export $(cat build/docker/.env | xargs) && python3 $BP_REPO/d2k8s/d2k8s.py --registry 10.10.1.1:30000 --daemon-services otelcol-ctr build/docker/docker-compose.yml build/k8s

cd $BP_REPO/examples/sockshop && kubectl delete -f build/k8s/ --ignore-not-found=true && sleep 60 && kubectl apply -f build/k8s/

kubectl patch service frontend-ctr -p '{"spec":{"type":"NodePort"}}' && kubectl patch service jaeger-ctr -p '{"spec":{"type":"NodePort"}}'
