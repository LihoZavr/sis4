FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /catalog ./cmd/catalog

FROM alpine:3.21
RUN adduser -D -u 10001 app
USER app
COPY --from=build /catalog /catalog
EXPOSE 8080
ENTRYPOINT ["/catalog"]
