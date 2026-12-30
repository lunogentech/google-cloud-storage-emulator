FROM golang:1.27 AS build
ARG SDK_VERSION=v1.72.0
ENV CGO_ENABLED=0
WORKDIR /suite
COPY go.mod go.sum ./
RUN go get cloud.google.com/go/storage@v${SDK_VERSION#v} && go mod download
# Compiles the dependencies in a layer of their own.
RUN go build cloud.google.com/go/storage/transfermanager cloud.google.com/go/storage/control/apiv2 cloud.google.com/go/storage/dataflux cloud.google.com/go/storage/experimental
COPY surface ./surface
RUN go run ./surface > surface.txt
COPY *.go ./
RUN go build -o suite .

FROM alpine:3
COPY --from=build /suite/suite /suite/surface.txt /
CMD ["/suite"]
