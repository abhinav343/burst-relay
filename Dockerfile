FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-X main.built=$VERSION" -o /out/ ./cmd/burst-relay ./cmd/burstctl ./cmd/gcn-sim
# The libraries' licences ask that their text goes along with the programs.
RUN mkdir -p /out/licences/go && cp "$(go env GOROOT)/LICENSE" /out/licences/go/ && \
    go list -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Dir}}{{end}}{{end}}' ./cmd/burst-relay ./cmd/burstctl ./cmd/gcn-sim | sort -u | \
    while read -r path dir; do \
      mkdir -p "/out/licences/$path" && cp "$dir"/LICENSE* "/out/licences/$path/" || exit 1; \
      for f in "$dir"/NOTICE*; do if [ -f "$f" ]; then cp "$f" "/out/licences/$path/" || exit 1; fi; done; \
    done

# Only the programs: no shell, and they don't run as root.
FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/ /
ENTRYPOINT ["/burst-relay"]
