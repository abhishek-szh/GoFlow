# Builds one service: docker build --build-arg SERVICE=order -f deployments/docker/Dockerfile .
# Another registry for the base image: --build-arg GO_IMAGE=mirror.gcr.io/library/golang:1.27.5-alpine
ARG GO_IMAGE=golang:1.27.5-alpine
FROM ${GO_IMAGE} AS build
ARG SERVICE
ARG GOPROXY=https://proxy.golang.org,direct
WORKDIR /src
COPY contracts contracts
COPY pkg pkg
COPY services/${SERVICE} services/${SERVICE}
# The caches are shared by all services, so common packages compile once.
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    cd services/${SERVICE} && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /service ./cmd/${SERVICE}

# Nothing but the binary: no shell, no packages to patch. It checks its own health.
FROM scratch
COPY --from=build /service /service
USER 65532:65532
EXPOSE 8080 9090
HEALTHCHECK --interval=5s --timeout=3s --start-period=30s CMD ["/service", "healthcheck"]
ENTRYPOINT ["/service"]
