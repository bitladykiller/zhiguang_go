FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/mysql-failover ./cmd/mysql-failover
COPY internal/mysqlfailover ./internal/mysqlfailover
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 go build -o /mysql-failover ./cmd/mysql-failover

FROM alpine:3.21
COPY --from=build /mysql-failover /usr/local/bin/mysql-failover
ENTRYPOINT ["mysql-failover"]
