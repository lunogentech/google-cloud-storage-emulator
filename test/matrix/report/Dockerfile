FROM golang:1.27 AS build
WORKDIR /build
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /report *.go

FROM scratch
COPY --from=build /report /report
WORKDIR /src
ENTRYPOINT ["/report"]
