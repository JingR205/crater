FROM golang:1.25.4 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/snapshotd ./cmd/snapshotd
COPY internal/overlayexport ./internal/overlayexport
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/snapshotd ./cmd/snapshotd

FROM alpine:3.22
LABEL org.opencontainers.image.source="https://github.com/raids-lab/crater"
LABEL org.opencontainers.image.description="Crater on-demand overlay export daemon"
LABEL org.opencontainers.image.licenses="Apache-2.0"
COPY LICENSE NOTICE /usr/share/doc/crater/
COPY --from=build /out/snapshotd /snapshotd
EXPOSE 8080
USER root
CMD ["/snapshotd"]
