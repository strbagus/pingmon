FROM golang:1.24-alpine AS builder
WORKDIR /src
ENV GOTOOLCHAIN=auto
COPY app/go.mod ./
RUN go mod download
COPY app/ ./
RUN go mod tidy && CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/pingmon .

FROM alpine:3.21
RUN apk add --no-cache iputils-ping ca-certificates tzdata
WORKDIR /app
COPY --from=builder /out/pingmon /app/pingmon
RUN mkdir -p /data
EXPOSE 8080
ENTRYPOINT ["/app/pingmon"]
