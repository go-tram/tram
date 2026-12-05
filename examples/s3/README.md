# Object storage sink example (S3)

This example sends OTLP logs, metrics and traces to the SeaweedFS S3-compatible endpoint.

## Kubernetes

Run `task quickstart:up` and leave it running. In another terminal, deploy SeaweedFS and the S3 Stream from the repository root. The Stream uses the `demo` Engine on port `4333`, so it can run alongside the quickstart Stream on port `4318`. [Quickstart setup](../quickstart/README.md)

```sh
kubectl --context kind-tram-quickstart -n default apply \
  -f examples/s3/seaweedfs.yaml \
  -f examples/k8s/examples/engine.yaml \
  -f examples/k8s/examples/otlp_s3.yaml
kubectl --context kind-tram-quickstart -n default rollout status deployment/seaweedfs --timeout=120s
kubectl --context kind-tram-quickstart -n default wait stream/otlp-s3 --for=jsonpath='{.status.mounted}'=true --timeout=120s
kubectl --context kind-tram-quickstart -n default port-forward service/tram-engine-demo 4333:4333
```

For an existing cluster with the Tram manager installed, use its kubeconfig context. Deploy the Engine, Stream and SeaweedFS in the same namespace. The SeaweedFS Deployment uses an `emptyDir` volume, so it loses the archive when Kubernetes replaces the Pod.

### Send a log and verify the upload

With the Engine port forward running, send the sample OTLP log from another terminal at the repository root.

```sh
curl -fsS -X POST http://localhost:4333/v1/logs \
  -H 'Content-Type: application/json' \
  --data-binary @examples/quickstart/log.json
```

In a separate terminal, forward the SeaweedFS S3 endpoint.

```sh
kubectl --context kind-tram-quickstart -n default port-forward service/seaweedfs 18333:8333
```

List the uploaded objects with the AWS CLI and the example credentials.

```sh
AWS_ACCESS_KEY_ID=admin AWS_SECRET_ACCESS_KEY=admin123 \
  aws --endpoint-url http://127.0.0.1:18333 --region eu-central-1 \
  s3 ls s3://otlp/logs/quickstart/ --recursive
```

The sample writes a gzip-compressed OTLP protobuf object under `logs/quickstart/<year>/<month>/<day>/<uuidv7>.pb.gz`. All three signals use separate UTC date prefixes, and logs also use the `service.name` resource attribute.

## Standalone Tram

The [JSON stream](../config/otlp_s3.json) uses `http://localhost:8333`. To use the Kubernetes SeaweedFS instance from standalone Tram, forward it with `kubectl port-forward service/seaweedfs 8333:8333`. For another S3 endpoint, set the endpoint, bucket and credentials under `s3` in the JSON stream.
