
FROM golang:1.25-alpine AS build

WORKDIR /src

RUN apk add --no-cache ca-certificates git

COPY go.mod ./
COPY . .

# Generate go.sum and resolve all direct and transitive dependencies.
RUN go mod tidy

# Build the Raft storage node.
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" \
    -o /out/kvnode ./cmd/kvnode


FROM alpine:3.21

RUN apk add --no-cache ca-certificates \
    && addgroup -S app \
    && adduser -S app -G app

WORKDIR /app

COPY --from=build /out/kvnode /usr/local/bin/kvnode

RUN mkdir -p /data && chown -R app:app /data

USER app

EXPOSE 8080 7000

ENTRYPOINT ["/usr/local/bin/kvnode"]
