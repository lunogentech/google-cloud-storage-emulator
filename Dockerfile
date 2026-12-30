FROM --platform=$BUILDPLATFORM golang:1.27 AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/gcs-emulator ./cmd/gcs-emulator \
 && mkdir -p /out/data

FROM scratch
COPY --from=build /out/gcs-emulator /gcs-emulator
# Named volumes mounted here inherit the ownership.
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532:65532
EXPOSE 4443
HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --start-interval=200ms CMD ["/gcs-emulator", "healthcheck"]
ENTRYPOINT ["/gcs-emulator"]
