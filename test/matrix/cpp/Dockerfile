FROM mambaorg/micromamba:2.10.0-debian13-slim
USER root
# Ready-made gRPC, protobuf, abseil and OpenTelemetry for all versions of the library. google-cloud-cpp itself is compiled:
# its packages lack storage_grpc and storagecontrol, and end with 2.43 for 2.x.
RUN micromamba create -qy -p /opt/env -c conda-forge libgrpc=1.85.5 libprotobuf=7.35.1 libopentelemetry-cpp=1.30.0 libopentelemetry-cpp-headers=1.30.0 \
      libabseil libcrc32c libcurl openssl zlib nlohmann_json gxx_linux-64 cmake ninja ccache \
 && micromamba clean -qay
ARG SDK_VERSION=3.15.0
ADD https://github.com/googleapis/google-cloud-cpp/archive/v${SDK_VERSION}.tar.gz /tmp/sdk.tar.gz
# First sed: the packaged OpenTelemetry has its own string_view, conda-forge patches this line of 3.x as well.
# Second sed: the installed configuration wants the telemetry exporters even if they were left out.
RUN --mount=type=tmpfs,target=/build \
    tar xzf /tmp/sdk.tar.gz -C /build --strip-components=1 \
 && sed -i 's/StartInternal(std::string_view/StartInternal(opentelemetry::nostd::string_view/' /build/google/cloud/internal/async_read_write_stream_tracing.h \
 && sed -i '/google_cloud_cpp_opentelemetry/d' /build/google/cloud/storage/config-grpc.cmake.in \
 && micromamba run -p /opt/env sh -ec 'cmake -GNinja -S/build -B/build/out -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_STANDARD=17 \
      -DCMAKE_INSTALL_PREFIX=/opt/env -DCMAKE_INSTALL_LIBDIR=lib -DBUILD_SHARED_LIBS=ON -DBUILD_TESTING=OFF \
      -DGOOGLE_CLOUD_CPP_ENABLE=storage_grpc,storagecontrol,-monitoring,-trace,-opentelemetry \
      -DGOOGLE_CLOUD_CPP_ENABLE_EXAMPLES=OFF -DGOOGLE_CLOUD_CPP_WITH_MOCKS=OFF \
   && ninja -C /build/out -j12 \
   && cmake --install /build/out --strip'
WORKDIR /suite
COPY surface.pl .
RUN cd /opt/env/include/google/cloud && perl /suite/surface.pl storage/*.h storage/async/*.h storagecontrol/v2/storage_control_client.h > /suite/surface.txt
COPY CMakeLists.txt *.h *.cc ./
RUN --mount=type=cache,target=/ccache --mount=type=tmpfs,target=/build CCACHE_DIR=/ccache \
    micromamba run -p /opt/env sh -c 'cmake -GNinja -B/build . && ninja -C /build -j12 && cp /build/suite .'
CMD ["./suite"]
