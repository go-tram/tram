# 0020: A Web UI in the Manager That Acts as Its User

- **Status:** Accepted; the sign-in is superseded by [0022](0022-oauth2-proxy-signs-in-to-the-ui.md)
- **Date:** 2026-11-30

## Context

Operating TRAM on Kubernetes takes `kubectl` for Engines and Streams and the `tram` CLI to validate, test and tap streams. Customers often have neither the tools nor access to the resources the manager generates, and a page that shows the Engines, their Streams and what goes wrong is easier to hand to them than a set of commands. A UI has to answer three questions: where it runs, how it changes streams, and whose permissions it uses.

## Decision

- **In the manager**: `tram manager --ui-address` serves the UI from the manager's binary, which embeds the built frontend (`web/`, Vue). Every replica serves it, not only the leader, since it only reads and writes resources and does not reconcile. The manager is the one TRAM component that knows all Engines and is already deployed by the chart
- **Changes only through the resources**: the UI creates, updates, patches and deletes `Engine` and `Stream` resources, never the streams of the instances through their API, which the operator would undo ([0018](0018-resources-own-their-streams.md)). An update carries the `resourceVersion` it was made from, so a concurrent change is a conflict; unknown fields are refused with strict field validation
- **As the signed-in user**: users sign in with OIDC, and every request to the Kubernetes API impersonates the user and the groups of the ID token. The cluster's RBAC authorizes each request, including the port forwards of the tap and reading the secrets a Stream refers to when it is validated. The UI has no permission model of its own. This keeps [0009](0009-no-authentication-in-tram.md) for the instances: the UI authenticates only to find out whom to impersonate, and authorizes nothing itself
- **Checks from the binary**: validating, testing and listing components use the same code as `tram validate`, `tram test` and `tram components`, handed to the UI by `cmd/tram`; the UI's package knows no components
- **Tap through the API server**: the UI taps like `tram tap --kube`, with a port forward to every pod of the Stream's Engines as the user, and streams the events to the browser as server-sent events
- **No sign-in only on loopback**: `--ui-auth=none` uses the manager's own credentials and is only accepted on a loopback address, so it is reached through `kubectl port-forward`, by those who may port-forward to the manager

## Consequences

- The manager's service account may impersonate any user and group, cluster-wide, since users and groups are not namespaced. Whoever controls the manager's pod can act as anyone; the chart grants it only with the UI
- Users need RBAC for what they do in the UI, like for `kubectl`; the operator documentation lists the permissions
- User names and groups must match what the API server knows, so the prefixes of the UI follow the API server's OIDC flags
- Sessions are encrypted cookies; all replicas need the same key, and a sign-in lasts a fixed time without refreshing tokens
- Validating and testing build stages in the manager's process, which needs memory for them
- Building the image needs Node.js for the frontend; a Go build without it embeds no frontend and the UI says how to build it

## Alternatives

- **A deployment of its own**: separates the UI from the reconciling manager, but adds a component to deploy and secure, for a UI that needs neither the leader nor more than API access
- **The manager's permissions for everyone signed in**: every user could do what the manager can, in every namespace; a permission model in the UI would duplicate RBAC
- **The users' tokens instead of impersonation**: the API server would need to accept the UI's OIDC client, which managed clusters often do not allow
- **Writing through the API of the instances**: the operator would undo every change
- **Server-rendered pages**: less to build, but the YAML editor with diff and the live tap need a client application anyway
