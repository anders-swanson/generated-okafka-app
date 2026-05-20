# OKafka Transactional Events

Small Java 21 sample for Oracle AI Database Transactional Event Queues through the Oracle Kafka API.

The app publishes a string event with a transactional OKafka producer and consumes it with a transactional OKafka consumer:

- `TransactionalEventProducer` sends a `ProducerRecord` and inserts into `produced_events` on `producer.getDBConnection()` before `commitTransaction()`.
- `TransactionalEventConsumer` inserts into `consumed_events` on `consumer.getDBConnection()` and calls `commitSync()` only after database work succeeds.
- `TopicAdmin` creates the TxEventQ topic through the standard Kafka `Admin` API with replication factor `0`.
- `TransactionalEventsIT` starts Oracle Free with Testcontainers, grants the OKafka privileges, creates a topic, and verifies producer commit, producer abort, and consumer rollback behavior.

## Run Tests

```shell
mvn verify
```

The integration tests require Docker because they start `gvenzl/oracle-free:23.26.1-slim-faststart`.

## Run The App

Create an OKafka config directory containing `ojdbc.properties`:

```properties
user = testuser
password = Welcome123#
```

Then run with local PLAINTEXT settings:

```shell
OKAFKA_TNS_ADMIN=/path/to/okafka-config \
OKAFKA_BOOTSTRAP_SERVERS=localhost:1521 \
OKAFKA_SERVICE_NAME=freepdb1 \
OKAFKA_TOPIC=TX_EVENTS \
OKAFKA_CONSUMER_GROUP=TX_EVENTS_APP \
mvn -q exec:java -Dexec.mainClass=com.example.okafka.transactions.TransactionalEventsApp
```

For wallet-based SSL, set `OKAFKA_SECURITY_PROTOCOL=SSL`, point `OKAFKA_TNS_ADMIN` at the wallet directory, and set `OKAFKA_TNS_ALIAS`.
