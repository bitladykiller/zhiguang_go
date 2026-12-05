FROM alpine:3.21 AS client
ARG TARGETARCH
RUN apk add --no-cache curl libarchive-tools && \
    case "$TARGETARCH" in \
      arm64) arch=aarch64; hash=606d8ed70c9a9aa041f2114f02c98b40ea61d75976d0d66a6c6dd32e72762f14 ;; \
      amd64) arch=x86_64; hash=e44fed1ee39b720446cd6f929670e67682849bfb1cb1fe5118b047ada4eb33cf ;; \
      *) exit 1 ;; \
    esac && \
    curl -fsSL "https://repo.mysql.com/yum/mysql-8.0-community/el/8/$arch/mysql-community-client-8.0.30-1.el8.$arch.rpm" -o /tmp/client.rpm && \
    echo "$hash  /tmp/client.rpm" | sha256sum -c - && \
    mkdir /client && bsdtar -xf /tmp/client.rpm -C /client ./usr/bin/mysqlbinlog

FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/mysql-backup ./cmd/mysql-backup
COPY internal/mysqlbackup ./internal/mysqlbackup
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 go build -o /mysql-backup ./cmd/mysql-backup

FROM mysql:8.0.30
COPY --from=client /client/usr/bin/mysqlbinlog /usr/local/bin/mysqlbinlog
COPY --from=build /mysql-backup /usr/local/bin/mysql-backup
USER mysql
ENTRYPOINT ["mysql-backup"]
