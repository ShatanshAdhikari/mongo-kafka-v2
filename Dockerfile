FROM confluentinc/cp-kafka-connect:7.6.0
RUN curl -sL "https://hub-downloads.confluent.io/api/plugins/mongodb/kafka-connect-mongodb/versions/3.0.0/mongodb-kafka-connect-mongodb-3.0.0.zip" \
      -o /tmp/mongodb-connector.zip && \
    confluent-hub install --no-prompt /tmp/mongodb-connector.zip && \
    rm /tmp/mongodb-connector.zip
