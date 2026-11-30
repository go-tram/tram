# 0021: The UI Reads and Writes Through a Proxied Kubernetes API

- **Status:** Accepted
- **Date:** 2026-11-30

## Context

The manager serves the UI through endpoints it implements itself ([0020](0020-manager-web-ui.md)): one handler per route that decodes the Kubernetes objects, trims or joins them, and writes its own response shape. Reading an Engine's pods, jobs and volumes is aggregated server-side; every field the UI shows needs manager code before it needs frontend code. The UI polls on an interval because its API has no watch. The frontend's types are generated from the CRDs already, yet the handlers re-encode the objects into shapes that fit none of them.

What the UI needs from the manager is not the processing but the access: a way to reach the API server as the signed-in user. The Kubernetes API already has the right shape — resources, verbs, watch — and RBAC already decides every request ([0020](0020-manager-web-ui.md)).

## Decision

- **A proxy, not endpoints**: the UI's `/api` routes become a translation to Kubernetes API requests, forwarded under the caller's identity as [0020](0020-manager-web-ui.md) impersonation. The manager no longer decodes or re-encodes resource bodies; status code and body of the API server's answer pass through as they are, including its `Status` errors, so the cluster's RBAC refusals reach the user
- **A fixed allowlist**: only `engines` and `streams` (create, get, list, watch, update, patch, delete, with `?dryRun`) and, read-only, `namespaces`, `storageclasses`, `pods`, `jobs`, `persistentvolumeclaims` and `events`, pass. A request for anything else — other resources, other verbs, subresources — is refused with `403` by the manager before it leaves the pod. The manager does not become a gateway to the cluster
- **Composition in the frontend**: the detail views read what an Engine consists of through proxied lists with label and field selectors — its pods, jobs, claims and events — instead of the manager aggregating them. The frontend already caches and composes reads with its query layer
- **Watch passes through**: a proxied `?watch=true` request streams the API server's chunked answer, and the frontend watches resources instead of polling. The proxy adds nothing to the stream: the client that watches is the browser, through the manager's impersonation
- **What is not the API stays with the manager**: the session, the component list and the checks of [0020](0020-manager-web-ui.md) run manager code, not the API server's, and keep their endpoints. The tap and the metrics keep theirs until their own decision

## Consequences

- The UI's payloads are raw Kubernetes objects and lists; the types generated from the CRDs describe them, so the frontend loses its parallel response shapes
- The detail views issue several requests where the manager issued one aggregation; the query layer caches and deduplicates them, and watch keeps them current without polling
- Label selectors that the aggregation used move into the frontend, next to the views that show their results
- The manager's `resources.go` and `kube.go` shrink to the proxy and the checks; a new field shown in the UI no longer needs manager code
- The allowlist is a contract: extending it is a deliberate decision, tested like one, and the UI never assumes it grew
- A user needs RBAC for the supporting resources the detail views read, like `pods`; the operator documentation lists more permissions than before

## Alternatives

- **Keep the endpoints**: the status quo; every view of the UI costs manager code twice, once for the shape and once for the polling
- **Proxy with server-side aggregation kept**: the detail endpoints survive the proxy and keep their joins; the manager keeps the code the proxy was to remove, and the reads cannot benefit from watch
- **An unrestricted proxy**: forward whatever the route says; the manager becomes a gateway to the whole cluster for anyone signed in, and the manager's own permissions, not the user's, would be the only limit
- **Aggregation in the frontend through its own Kubernetes access**: the browser talks to the API server directly; that needs the cluster to accept the browser, which managed clusters usually do not, and repeats [0020](0020-manager-web-ui.md)'s token discussion
