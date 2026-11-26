# Pin Kafka to 3.9.2 (KRaft) for lua-resty-kafka Compatibility

APISIX `kafka-logger` relies on `lua-resty-kafka`, which only implements legacy MessageSet Produce API versions 0–2. Apache Kafka 4.x removed v0/v1 message format support under KIP-724, causing immediate `UnsupportedVersionException` failures at connection time; therefore, we pin the broker image to `apache/kafka:3.9.2` in single-node KRaft mode with `api_version: 2`.
