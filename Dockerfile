FROM golang:1.22-alpine AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY main.go .
RUN CGO_ENABLED=0 go build -o sqs-exporter .

FROM alpine:3.20
COPY --from=builder /app/sqs-exporter /usr/local/bin/sqs-exporter
EXPOSE 9106
CMD ["sqs-exporter"]
