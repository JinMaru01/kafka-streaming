FROM confluentinc/cp-kafka-connect:7.6.1

# --- Connectors -------------------------------------------------------------
# Debezium PostgreSQL source connector (CDC from Postgres WAL)
RUN confluent-hub install --no-prompt debezium/debezium-connector-postgresql:2.5.4

# Confluent JDBC connector (used here as the Oracle SINK)
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.7.6

# --- Oracle JDBC driver -----------------------------------------------------
# The JDBC sink connector needs the Oracle thin driver on its classpath.
# ojdbc11 is published on Maven Central and is free to redistribute.
ARG OJDBC_VERSION=23.4.0.24.05
RUN curl -fSL \
      "https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc11/${OJDBC_VERSION}/ojdbc11-${OJDBC_VERSION}.jar" \
      -o /usr/share/confluent-hub-components/confluentinc-kafka-connect-jdbc/lib/ojdbc11.jar

# --- Make the Debezium ExtractNewRecordState SMT visible to the sink --------
# The sink plugin runs in its own classloader; copy Debezium's transform +
# core jars into the JDBC connector's lib so the "unwrap" SMT resolves.
RUN cp /usr/share/confluent-hub-components/debezium-debezium-connector-postgresql/lib/debezium-core-*.jar \
       /usr/share/confluent-hub-components/debezium-debezium-connector-postgresql/lib/debezium-api-*.jar \
       /usr/share/confluent-hub-components/confluentinc-kafka-connect-jdbc/lib/
