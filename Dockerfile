# Один образ на оба сервиса: какой запустить — выбирает команда (ledger или payments)
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# Версия — из файла VERSION (единственный источник), попадает в каждую строку лога
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X github.com/A160LKN/aqsha/internal/platform.Version=$(cat VERSION)" -o /out/ ./cmd/ledger ./cmd/payments

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /usr/local/bin/
USER nonroot
EXPOSE 9090 9100
