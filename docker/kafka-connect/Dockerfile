FROM confluentinc/cp-kafka-connect-base:7.5.0

# Install Debezium PostgreSQL and MySQL connectors
RUN confluent-hub install --no-prompt debezium/debezium-connector-postgresql:2.5.0 \
    && confluent-hub install --no-prompt debezium/debezium-connector-mysql:2.5.0 \
    && confluent-hub install --no-prompt confluentinc/kafka-connect-avro-converter:7.5.0

# Confluent Avro added # clean code
# assert tests
# inline docs
# style imports
# clean logging