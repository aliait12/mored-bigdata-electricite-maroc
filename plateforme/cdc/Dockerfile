# Kafka Connect (meme image que Kafka) + connecteur Debezium pour PostgreSQL (telecharge depuis Maven Central)
FROM apache/kafka:4.0.0
# version de Debezium : changer aussi l'empreinte si on la modifie
ARG DEBEZIUM_VERSION=3.8.0.Final
# empreinte SHA-256 de l'archive officielle : la construction echoue si le fichier recu est different
ADD --checksum=sha256:2c06bbc7e25dda9c7abcd260fff326896a8b6f54b7e7a77beb1867cd27649346 \
    https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz \
    /tmp/debezium.tar.gz
USER root
RUN mkdir -p /opt/connect-plugins && tar -xzf /tmp/debezium.tar.gz -C /opt/connect-plugins && rm /tmp/debezium.tar.gz
USER appuser
COPY connect-distributed.properties /etc/mored-cdc/connect-distributed.properties
CMD ["/opt/kafka/bin/connect-distributed.sh", "/etc/mored-cdc/connect-distributed.properties"]
