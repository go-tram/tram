# syntax=docker/dockerfile:1

# Builds a static Tram binary and runs it on a minimal, non-root base image.
#
#   task image:build

ARG GO_VERSION=1.27
ARG NODE_VERSION=24

# The dispatcher's web UI, which the binary embeds. It is the same for every
# platform, so it is built once on the build machine's.
FROM --platform=$BUILDPLATFORM docker.io/library/node:${NODE_VERSION}-alpine AS ui
# The version the image names, which the UI's build bakes into its bundle;
# a build without one, e.g. task web:build, shows "dev".
ARG TRAM_VERSION=dev
WORKDIR /src/web
COPY web/package.json web/pnpm-lock.yaml web/pnpm-workspace.yaml ./
RUN corepack pnpm install --frozen-lockfile
COPY web/ ./
RUN corepack pnpm exec vue-tsc --noEmit && corepack pnpm exec vite build --outDir /out/dist

# The build stage runs on the build machine's platform and cross-compiles for
# the target, so building an image for another architecture needs no
# emulation.
FROM --platform=$BUILDPLATFORM docker.io/library/golang:${GO_VERSION} AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
COPY --from=ui /out/dist internal/adapters/k8scrd/internal/ui/dist
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/tram ./cmd/tram

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/tram /tram
# nonroot, by number: Kubernetes verifies runAsNonRoot only for a numeric
# user.
USER 65532:65532

# HTTP API and gRPC API. OTLP sources open the ports set in their specs.
EXPOSE 8080 50051

ENTRYPOINT ["/tram"]
# Inside a container, the APIs have to listen on all interfaces to be
# reachable through published ports.
CMD ["server", "--http-endpoint=0.0.0.0:8080", "--grpc-endpoint=0.0.0.0:50051"]
