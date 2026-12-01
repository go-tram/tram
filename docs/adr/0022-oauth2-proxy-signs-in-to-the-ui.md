# 0022: An oauth2-proxy Signs Users In to the UI

- **Status:** Accepted
- **Date:** 2026-11-30

## Context

[0020](0020-manager-web-ui.md) has the manager itself as the OIDC client of the UI: the authorization-code flow, the verification of ID tokens, encrypted session cookies shared by all replicas, a CSRF header, a fixed sign-in time without token refresh. That is several hundred lines of the most security-sensitive code in the repository, and none of it is what TRAM is for: every reviewer and auditor has to trust TRAM's cryptography, and every fix to it ships with a TRAM release.

The UI needs an authenticated user to impersonate ([0020](0020-manager-web-ui.md)) — not OIDC of its own. Signing in is a solved problem with maintained components: oauth2-proxy speaks OIDC, refreshes tokens, keeps its session, and passes the identity on in headers.

## Decision

- **An oauth2-proxy in front**: the chart runs oauth2-proxy as a sidecar of the manager's pod. It is the UI's only door: it signs users in with the OIDC provider and forwards to the UI with the `X-Forwarded-User` and `X-Forwarded-Groups` headers, which it sets from the claims of the user's token
- **`--ui-auth=proxy`**: the manager takes the identity of a request from those headers and impersonates it, exactly as it impersonated the identity of the session before ([0020](0020-manager-web-ui.md)); the cluster's RBAC still decides every request. The UI listens on a loopback address, so only the sidecar can reach it — which is what makes its headers trustworthy. `--ui-auth=none` stays as it is
- **`--ui-auth=oidc` is gone**: the manager no longer speaks OIDC. The issuer, client and claim mapping move from the manager's flags to oauth2-proxy's configuration, which the chart owns; a deployment with `ui.auth=oidc` switches to `ui.auth=proxy` in the same upgrade. Sign-out is oauth2-proxy's `/oauth2/sign_out`, which the UI links to

## Consequences

- The UI's OIDC client, its session cookies and the go-oidc dependency are deleted: no session store in the manager, no session key that all replicas share, no CSRF state to keep correct
- The manager's pod gets a second container and a secret of its own: oauth2-proxy's cookie secret and client secret. The chart wires the flags; the values carry the provider
- A sign-in lasts as long as oauth2-proxy's session, which refreshes tokens; the manager no longer decides
- The identity is only as trustworthy as the way to the UI: the loopback address is what keeps the headers safe, as it keeps `--ui-auth=none`. Do not put the UI's port on an interface in proxy mode
- The user names and groups must still match what the API server knows, as [0020](0020-manager-web-ui.md): oauth2-proxy's claim mapping replaces the manager's prefix flags, and takes their place in the operator documentation

## Alternatives

- **Keep the manager as the OIDC client**: the status quo; the hand-written flow stays, and every audit of the UI includes an audit of a login implementation
- **An oauth2-proxy deployment of its own**: one component more to deploy and secure, for a UI that has to sit in the manager's pod anyway, since only there is its loopback address reachable
- **Trust the headers on any address**: whatever reaches the port names the user; the loopback restriction is the security model, not a detail
- **The users' tokens to the API server**: the API server would have to accept the UI's client, which managed clusters often do not allow ([0020](0020-manager-web-ui.md))
