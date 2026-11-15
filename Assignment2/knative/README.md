# Knative and Kubernetes resources

`knative/` holds the Knative Serving and Eventing resources, `k8s/` the two plain
Deployments that back them. Every file here is empty on purpose, and its header says what
belongs in it. See §2.6.

Apply order: `k8s/` first, so Garage and Redis answer before a function starts, then the
broker, then the services, then the triggers.

Build and load the images before you apply a service:

```bash
docker build --target measurement-api -t dev.local/measurement-api:dev ./services
minikube image load dev.local/measurement-api:dev
```

Knative may resolve an ordinary local tag against a registry even with
`imagePullPolicy: Never`, which leaves the revision in `RevisionMissing`. The `dev.local/`
prefix plus `minikube image load` avoids it.
