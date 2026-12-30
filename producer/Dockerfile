# GTFS-realtime producer: one static binary on distroless.
#
# Built from producer/ alone (see docker-compose.yml), so nothing else in
# the repository enters the build context. The final image is the binary,
# CA certificates for the HTTPS feeds, and tzdata -- no shell, no package
# manager, no interpreter -- and it runs as an unprivileged user.

FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/producer .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/producer /producer
# A soft heap target. Without it Go lets the heap reach twice the live set
# before collecting, and between polls the process sat at ~98 MiB holding
# garbage from the last 1 MB trip-updates feed. 40 MiB sits above the
# ~30 MB mid-poll peak, so the collector works harder near it rather than
# thrashing. Override with -e GOMEMLIMIT=... if feeds grow.
ENV GOMEMLIMIT=40MiB
USER nonroot:nonroot
ENTRYPOINT ["/producer"]
