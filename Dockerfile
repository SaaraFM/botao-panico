FROM golang:1.26-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/api ./cmd/api

FROM alpine:3.21

RUN apk add --no-cache ca-certificates \
    && mkdir -p /data \
    && chown nobody:nobody /data
WORKDIR /app
COPY --from=build /out/api /app/api

EXPOSE 8080
USER nobody

CMD ["/app/api"]
