FROM golang:1.26-alpine AS builder
WORKDIR /app
COPY go.mod ./
COPY . .
RUN go mod tidy && CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /kafkapulse-server ./cmd/server

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=builder /kafkapulse-server /usr/local/bin/kafkapulse-server
EXPOSE 8080
ENTRYPOINT ["kafkapulse-server"]
