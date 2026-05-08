FROM golang:1.21-alpine AS build
WORKDIR /app
COPY go.mod main.go ./
RUN go mod tidy
RUN CGO_ENABLED=0 go build -o notification-service .

FROM alpine:3.18
WORKDIR /app
COPY --from=build /app/notification-service .
CMD ["./notification-service"]
