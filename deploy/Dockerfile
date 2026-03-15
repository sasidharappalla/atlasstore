FROM golang:1.22-alpine AS builder

ARG SERVICE=gateway

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /service ./cmd/${SERVICE}

FROM alpine:3.19
RUN apk add --no-cache ca-certificates wget
COPY --from=builder /service /service
ENTRYPOINT ["/service"]
