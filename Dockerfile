FROM golang:1.21-alpine AS builder

WORKDIR /app

RUN apk add --no-cache git

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o push-service .

FROM alpine:3.19

RUN apk add --no-cache ca-certificates tzdata

WORKDIR /app

COPY --from=builder /app/push-service /app/push-service
COPY config.yaml /app/config.yaml

RUN mkdir -p /app/data

EXPOSE 8080

ENV PUSH_SERVER_HOST=0.0.0.0
ENV PUSH_SERVER_PORT=8080
ENV PUSH_STORAGE_DATA_DIR=/app/data

CMD ["/app/push-service"]
