# Examples with Test Cases

Every line file in this directory carries test cases in the `tests` field of its line. They are never run by loading the line; run them explicitly:

```bash
tram test examples/tests/otlp_with_filters.json
```

See [Testing a Line](../../docs.md#testing-a-line) for the format of test cases, and for running them in CI. The corresponding Kubernetes manifests of the examples live in [../k8s/examples/](../k8s/README.md).
