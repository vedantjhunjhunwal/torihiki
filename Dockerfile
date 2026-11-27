# syntax=docker/dockerfile:1
FROM golang:1.24 AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/torihiki ./cmd/torihiki

# distroless: no shell, no package manager, runs as non-root
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/torihiki /torihiki
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/torihiki"]
