# ---- build stage ----
FROM golang:1.27.2-alpine AS build
WORKDIR /src

# Cache deps first.
COPY go.mod go.sum ./
RUN go mod download

# Copy source and build a static binary.
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build \
    -trimpath \
    -ldflags="-s -w" \
    -o /out/gatekeeper ./cmd/gatekeeper

# ---- runtime stage ----
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/gatekeeper /gatekeeper
EXPOSE 8080 6060
USER nonroot:nonroot
ENTRYPOINT ["/gatekeeper"]