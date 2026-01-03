FROM golang:1.24-alpine AS builder

RUN apk add --no-cache git

# Set working directory
WORKDIR /app

COPY go.mod go.sum ./

RUN go mod download

# Copy the source code
COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o payment-service main.go

# --- Stage 2: Runner ---
FROM alpine:latest

RUN apk --no-cache add ca-certificates tzdata

# Create a non-root user for security
RUN addgroup -S appgroup && adduser -S appuser -G appgroup

WORKDIR /app

COPY --from=builder /app/payment-service .

USER appuser

EXPOSE 8080

CMD ["./payment-service"]
