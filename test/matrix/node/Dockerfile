FROM node:22-slim
# Other SDK versions run too, but the suite is only type-checked against the one it is written for.
ARG SDK_VERSION=9.1.0
ARG TYPED_VERSION=9.1.0
ARG CONTROL_VERSION=0.14.0
WORKDIR /suite
COPY package.json ./
RUN npm install --no-audit --no-fund --loglevel=error @google-cloud/storage@${SDK_VERSION} \
    @google-cloud/storage-control@${CONTROL_VERSION} typescript@7.1.2 @types/node@22
COPY tsconfig.json *.ts ./
RUN [ "$SDK_VERSION" != "$TYPED_VERSION" ] || npx tsc
CMD ["node", "--disable-warning=ExperimentalWarning", "suite.ts"]
