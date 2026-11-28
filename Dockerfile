ARG GO_VERSION=1.25.7
FROM --platform=$BUILDPLATFORM golang:${GO_VERSION}-alpine AS builder

ARG TARGETOS=linux
ARG TARGETARCH=amd64
ARG MAIN_PACKAGE=./cmd/controlplane

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -mod=readonly -trimpath -ldflags='-s -w' -o /control-plane "$MAIN_PACKAGE"

FROM alpine:3.20

WORKDIR /app

COPY --from=builder /control-plane /usr/local/bin/control-plane
COPY config/local.yml /app/config/local.yml

EXPOSE 8080

ENTRYPOINT ["control-plane"]
CMD ["-config", "/app/config/local.yml"]
