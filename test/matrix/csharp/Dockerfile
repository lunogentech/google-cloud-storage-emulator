FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
ARG SDK_VERSION=5.1.0
ENV DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1
WORKDIR /src
COPY Matrix.csproj ./
RUN dotnet restore -p:SdkVersion=${SDK_VERSION}
COPY *.cs ./
RUN dotnet publish --no-restore -p:SdkVersion=${SDK_VERSION} -o /suite

FROM mcr.microsoft.com/dotnet/runtime:10.0
COPY --from=build /suite /suite
CMD ["dotnet", "/suite/Matrix.dll"]
