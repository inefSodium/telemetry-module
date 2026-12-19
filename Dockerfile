# На первом этапе собираем Go-сервер и отдельный генератор нагрузки.
FROM golang:1.21.13-alpine AS build
WORKDIR /src
# Зависимости загружаются до копирования исходников и могут переиспользоваться из кэша сборки.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/server ./cmd/server
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/loadgen ./cmd/loadgen

# В образ запуска переносим готовые бинарники и конфигурацию, сервер работает от пользователя app.
FROM alpine:3.20
RUN apk add --no-cache ca-certificates && adduser -D -u 10001 app
WORKDIR /app
COPY --from=build /out/server /out/loadgen /app/
COPY config.yaml /app/config.yaml
USER app
EXPOSE 8080
ENTRYPOINT ["/app/server", "-config", "/app/config.yaml"]