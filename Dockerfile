# One image with all the programs. docker-compose.yml picks which one each
# service runs.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/ ./cmd/...

FROM alpine:3.24
# tzdata isn't strictly needed (the cleanup job has the time zones built
# in), but it makes `date` and friends right when you debug in the container.
RUN apk add --no-cache ca-certificates tzdata
COPY --from=build /out/ /usr/local/bin/
COPY deploy/gateway.yaml /etc/shop/gateway.yaml
USER nobody
