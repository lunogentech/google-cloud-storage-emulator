FROM dart:stable AS build
ARG SDK_VERSION=0.7.0
WORKDIR /suite
COPY pubspec.yaml ./
RUN sed -i "s/SDK_VERSION/${SDK_VERSION}/" pubspec.yaml && dart pub get
COPY bin/surface.dart bin/
RUN dart run bin/surface.dart > surface.txt
COPY bin/ bin/
RUN dart compile exe bin/suite.dart -o suite

FROM debian:stable-slim
WORKDIR /suite
COPY --from=build /suite/suite /suite/surface.txt ./
CMD ["./suite"]
