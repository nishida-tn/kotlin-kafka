FROM gradle:8.9-jdk17 AS builder

WORKDIR /kt/src

RUN apt-get update && \
    apt-get install build-essential librdkafka-dev -y

CMD ["tail", "-f", "/dev/null"]


