# Run from bash (Git Bash on Windows): the scripts and the test recipes need it.
MINIKUBE_PROFILE ?= minikube
SERVICES := measurement-api storage-function analytics-function report-function error-logger-function
SERVICE_MANIFESTS := $(foreach service,$(SERVICES),-f knative/$(service).yaml)
# build-and-load.sh reads it.
export MINIKUBE_PROFILE
# Where the tests reach the API: the Kourier port-forward and its Host header.
API ?= http://127.0.0.1:8090
HOST ?= measurement-api.default.example.com
# Where the Error Logger integration test posts CloudEvents: the Broker ingress port-forward.
BROKER_INGRESS ?= http://127.0.0.1:8081/default/default

.PHONY: cluster up down test test-unit test-api test-bruno

# A cluster of the size the assignment asks for.
cluster:
	minikube start -p $(MINIKUBE_PROFILE) --driver=docker --cpus=4 --memory=6g

# Order matters: backing services before the functions, images before the
# Knative Services, and the services before the triggers that point at them.
up:
	bash scripts/install-knative.sh
	kubectl apply -f k8s/
	kubectl rollout status deployment/redis --timeout=180s
	kubectl rollout status deployment/garage --timeout=180s
	kubectl wait --for=condition=complete job/garage-init --timeout=180s
	kubectl apply -f knative/broker.yaml
	kubectl wait --for=condition=Ready broker/default --timeout=180s
	bash scripts/build-and-load.sh
	kubectl apply $(SERVICE_MANIFESTS)
	kubectl wait --for=condition=Ready ksvc --all --timeout=300s
	kubectl apply -f knative/triggers.yaml
	kubectl wait --for=condition=Ready trigger --all --timeout=180s
	kubectl get ksvc,broker,trigger

# Removes the application and its data. Knative stays installed.
down:
	-kubectl delete --ignore-not-found -f knative/triggers.yaml
	-kubectl delete --ignore-not-found $(SERVICE_MANIFESTS)
	-kubectl delete --ignore-not-found -f knative/broker.yaml
	-kubectl delete --ignore-not-found -f k8s/

# Kourier and the Broker ingress are only reachable through port-forwards,
# which live for one recipe.
define with_forward
kubectl port-forward -n kourier-system svc/kourier 8090:80 >/dev/null 2>&1 & PF1=$$!; \
kubectl port-forward -n knative-eventing svc/broker-ingress 8081:80 >/dev/null 2>&1 & PF2=$$!; \
sleep 3; $(1); RC=$$?; kill $$PF1 $$PF2 2>/dev/null; exit $$RC
endef

test: test-unit test-api test-bruno

test-unit:
	cd services && pytest

test-api:
	$(call with_forward,cd tests && API_BASE_URL=$(API) API_HOST_HEADER=$(HOST) BROKER_INGRESS_URL=$(BROKER_INGRESS) pytest)

# Needs Node.js for npx.
test-bruno:
	$(call with_forward,cd bruno && npx --yes @usebruno/cli run --env "Port-forward")
