FROM mambaorg/micromamba:2.10.0-debian13-slim
ARG SDK_VERSION=3.15.0
USER root
RUN micromamba create -qy -p /opt/env -c conda-forge libgoogle-cloud-storage-devel=${SDK_VERSION} \
      gxx_linux-64 cmake ninja ccache libcurl zlib nlohmann_json \
 && micromamba clean -qay
WORKDIR /suite
COPY surface.pl .
RUN perl surface.pl /opt/env/include/google/cloud/storage/*.h > surface.txt
COPY CMakeLists.txt *.h *.cc ./
RUN --mount=type=cache,target=/ccache --mount=type=tmpfs,target=/build CCACHE_DIR=/ccache \
    micromamba run -p /opt/env sh -c 'cmake -GNinja -B/build . && ninja -C /build -j6 && cp /build/suite .'
CMD ["./suite"]
