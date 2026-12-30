# Generates the gRPC API from Google's published protos: make protos
FROM golang:1.27 AS build
RUN apt-get update -qq && apt-get install -qq -y --no-install-recommends protobuf-compiler libprotobuf-dev >/dev/null
RUN go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12 && go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
ARG GOOGLEAPIS=c103646a1383cfaedcf3c4c8aa6a33f6c5b27bf5
WORKDIR /protos
RUN curl -sSfL https://github.com/googleapis/googleapis/archive/$GOOGLEAPIS.tar.gz \
  | tar xz --strip-components=1 --wildcards '*/google/api/*.proto' '*/google/iam/v1/*.proto' '*/google/longrunning/*.proto' \
      '*/google/rpc/*.proto' '*/google/storage/*.proto' '*/google/type/*.proto'
COPY generate.sh /
RUN sh /generate.sh /out

FROM scratch
COPY --from=build /out/ /
