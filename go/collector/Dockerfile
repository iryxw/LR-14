FROM golang:1.27.5-bookworm AS build
WORKDIR /src
COPY go/collector/go.mod ./
COPY go/collector/*.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /collector .

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /collector /collector
WORKDIR /app
STOPSIGNAL SIGTERM
ENTRYPOINT ["/collector"]
