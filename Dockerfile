FROM --platform=$BUILDPLATFORM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/gcs-emulator ./cmd/gcs-emulator \
 && mkdir -p /out/data
# The licenses of everything in the binary have to be passed on with it.
COPY LICENSE /out/licenses/LICENSE
RUN go list -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Dir}}{{end}}{{end}}' ./cmd/gcs-emulator | sort -u | while read -r path dir; do \
      mkdir -p "/out/licenses/$path" && cp "$dir"/LICENSE* "$dir"/NOTICE* "/out/licenses/$path/" 2>/dev/null; ls "/out/licenses/$path" | grep -q LICENSE || exit 1; done \
 && mkdir -p /out/licenses/go && cp "$(go env GOROOT)/LICENSE" /out/licenses/go/

FROM scratch
COPY --from=build /out/gcs-emulator /gcs-emulator
COPY --from=build /out/licenses /licenses
# Named volumes mounted here inherit the ownership.
COPY --from=build --chown=65532:65532 /out/data /data
USER 65532:65532
EXPOSE 4443
HEALTHCHECK --interval=5s --timeout=3s --start-period=5s --start-interval=200ms CMD ["/gcs-emulator", "healthcheck"]
ENTRYPOINT ["/gcs-emulator"]
