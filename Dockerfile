FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd ./cmd
COPY internal ./internal
COPY proto ./proto
RUN go build -o /out/minidynamo ./cmd/minidynamo

FROM alpine:3.20
WORKDIR /app
COPY --from=build /out/minidynamo /app/minidynamo
COPY configs ./configs
EXPOSE 8080 9090
ENTRYPOINT ["/app/minidynamo"]
