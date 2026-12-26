FROM golang:1.26-alpine AS build-env
WORKDIR /go/src/blnk

COPY . .

RUN go build -o /blnk ./cmd/*.go

FROM alpine:3.22

# Backups invoke pg_dump. Keep a shell for Compose startup and zone data for TZ.
RUN apk add --no-cache ca-certificates postgresql16-client tzdata \
    && pg_dump --version | grep -F 'PostgreSQL) 16.' \
    && test -s /etc/ssl/certs/ca-certificates.crt \
    && test -f /usr/share/zoneinfo/Etc/UTC

COPY --from=build-env --chmod=755 /blnk /usr/local/bin/blnk

CMD ["blnk", "start"]

EXPOSE 8080
