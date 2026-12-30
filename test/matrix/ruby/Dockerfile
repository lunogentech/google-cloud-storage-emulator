FROM ruby:4.0-slim
ARG SDK_VERSION=1.63.1
ARG CONTROL_VERSION=1.5.0
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends build-essential >/dev/null && rm -rf /var/lib/apt/lists/*
RUN gem install --no-document google-cloud-storage-control -v "$CONTROL_VERSION"
RUN gem install --no-document google-cloud-storage -v "$SDK_VERSION"
WORKDIR /suite
COPY *.rb ./
CMD ["ruby", "suite.rb"]
