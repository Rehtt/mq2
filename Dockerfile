FROM golang:1.26 AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /mq-server ./cmd/server

FROM gcr.io/distroless/static-debian12
COPY --from=builder /mq-server /mq-server
ENV MQ_DATA_DIR=/data/data \
    MQ_RAFT_DIR=/data/raft-data
EXPOSE 9090 7000
VOLUME /data
ENTRYPOINT ["/mq-server"]
