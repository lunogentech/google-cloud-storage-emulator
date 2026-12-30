# Alpine rather than php:8.4-cli: it has packages of the gRPC and protobuf extensions, which PECL would compile for a long time.
FROM alpine:3.23 AS php
RUN apk add --no-cache php84 php84-pecl-grpc php84-pecl-protobuf php84-curl php84-openssl php84-mbstring php84-iconv php84-simplexml php84-dom php84-xml \
    php84-tokenizer php84-ctype php84-fileinfo php84-phar php84-posix composer && ln -sf php84 /usr/bin/php

FROM php AS deps
ARG SDK_VERSION=2.8.1
ARG CONTROL_VERSION=1.13.0
WORKDIR /suite
RUN composer init -q --name=matrix/php \
 && composer require -q --no-interaction --no-progress --optimize-autoloader google/cloud-storage:${SDK_VERSION} google/cloud-storage-control:${CONTROL_VERSION}

FROM php
WORKDIR /suite
COPY --from=deps /suite/vendor ./vendor
COPY *.php ./
RUN php -l suite.php && php -l harness.php
# Exceptions must not keep open gs:// files alive: closing them late would throw outside of the feature.
CMD ["php", "-d", "memory_limit=512M", "-d", "zend.exception_ignore_args=1", "suite.php"]
