FROM composer:2 AS deps
ARG SDK_VERSION=2.8.1
WORKDIR /suite
RUN composer init -q --name=matrix/php && composer config platform.php 8.4.0 \
 && composer require -q --no-interaction --no-progress --optimize-autoloader --ignore-platform-req='ext-*' google/cloud-storage:${SDK_VERSION}

FROM php:8.4-cli
WORKDIR /suite
COPY --from=deps /suite/vendor ./vendor
COPY *.php ./
RUN php -l suite.php && php -l harness.php
# Exceptions must not keep open gs:// files alive: closing them late would throw outside of the feature.
CMD ["php", "-d", "memory_limit=512M", "-d", "zend.exception_ignore_args=1", "suite.php"]
