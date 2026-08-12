FROM eclipse-temurin:21-jre-jammy

ARG DATOMIC_VERSION=1.0.7277
ENV DATOMIC_VERSION=${DATOMIC_VERSION}

RUN apt-get update \
  && apt-get install -y --no-install-recommends curl unzip ca-certificates \
  && rm -rf /var/lib/apt/lists/* \
  && curl -fsSL \
    "https://datomic-pro-downloads.s3.amazonaws.com/${DATOMIC_VERSION}/datomic-pro-${DATOMIC_VERSION}.zip" \
    -o /tmp/datomic.zip \
  && unzip -q /tmp/datomic.zip -d /opt \
  && mv "/opt/datomic-pro-${DATOMIC_VERSION}" /opt/datomic \
  && rm /tmp/datomic.zip

COPY transactor.properties /opt/datomic/transactor.properties

WORKDIR /opt/datomic
EXPOSE 4334 4335 4336
VOLUME ["/opt/datomic/data"]

CMD ["bin/transactor", "transactor.properties"]
