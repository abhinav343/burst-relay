FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-X main.built=$VERSION" -o /out/ ./cmd/burst-relay ./cmd/burstctl ./cmd/gcn-sim

# Only the programs: no shell, and they don't run as root.
FROM gcr.io/distroless/static-debian13:nonroot
COPY --from=build /out/ /
ENTRYPOINT ["/burst-relay"]
