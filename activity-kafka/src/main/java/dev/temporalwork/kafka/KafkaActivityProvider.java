package dev.temporalwork.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.plugin.ActivityHandler;
import dev.temporalwork.plugin.ActivityProvider;
import dev.temporalwork.plugin.ActivityRequest;
import dev.temporalwork.plugin.ActivityServices;
import dev.temporalwork.plugin.PermanentActivityException;
import dev.temporalwork.plugin.Publication;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.errors.ApiException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.pf4j.Extension;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static dev.temporalwork.plugin.JsonValues.*;

@Extension
public final class KafkaActivityProvider implements ActivityProvider {
    @Override
    public String kind() {
        return "kafka.publish";
    }

    @Override
    public ActivityHandler create(ObjectNode definition, ActivityServices services) {
        ObjectNode connection = services.connection(requiredText(definition, "connection"));
        String topic = requiredText(definition, "topic");
        JsonNode key = definition.path("key").deepCopy();
        int timeout = integer(definition, "publish-timeout-ms", 10_000, 1_000);
        Publication publication = new Publication(definition, services);

        Properties config = new Properties();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, requiredText(connection, "bootstrap-servers"));
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, (long) timeout);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, timeout);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, Math.min(timeout, 5_000));
        config.put(ProducerConfig.LINGER_MS_CONFIG, 0L);
        if (connection.has("client-id")) {
            config.put(ProducerConfig.CLIENT_ID_CONFIG, requiredText(connection, "client-id"));
        }
        if (connection.has("compression-type")) {
            config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, requiredText(connection, "compression-type"));
        }
        config.put("security.protocol", text(connection, "security-protocol", "PLAINTEXT"));
        if (connection.has("sasl-mechanism")) {
            config.put(SaslConfigs.SASL_MECHANISM, requiredText(connection, "sasl-mechanism"));
        }
        if (connection.has("sasl-jaas-env")) {
            config.put(SaslConfigs.SASL_JAAS_CONFIG, services.environmentVariable(
                    requiredText(connection, "sasl-jaas-env")));
        }

        if (connection.has("ssl-truststore-location")) {
            config.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, requiredText(connection, "ssl-truststore-location"));
        }
        if (connection.has("ssl-truststore-type")) {
            config.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, requiredText(connection, "ssl-truststore-type"));
        }
        if (connection.has("ssl-truststore-password-env")) {
            config.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, services.environmentVariable(
                    requiredText(connection, "ssl-truststore-password-env")));
        }

        return new ActivityHandler() {
            private KafkaProducer<String, String> producer;

            private synchronized KafkaProducer<String, String> producer() {
                if (producer == null) {
                    producer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer());
                }
                return producer;
            }

            @Override
            public JsonNode execute(ActivityRequest request) throws Exception {
                Publication.Message message = publication.resolveMessage(request);
                JsonNode keyValue = key.isMissingNode() ? JSON.nullNode() : resolve(key, request.context());
                String messageKey = keyValue.isNull() ? null : scalarText(keyValue, "key");
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, messageKey, message.json());
                message.headers().forEach((name, value) ->
                        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8)));
                try {
                    RecordMetadata metadata = producer().send(record).get(timeout, TimeUnit.MILLISECONDS);
                    return publication.result(JSON.objectNode().put("event_id", message.eventId())
                            .put("topic", metadata.topic()).put("partition", metadata.partition())
                            .put("offset", metadata.offset()));
                } catch (ExecutionException failure) {
                    if (failure.getCause() instanceof ApiException api && !(api instanceof RetriableException)) {
                        throw new PermanentActivityException("Kafka publish rejected: " + api.getClass().getSimpleName());
                    }
                    throw failure;
                } catch (ApiException failure) {
                    if (failure instanceof RetriableException) {
                        throw failure;
                    }
                    throw new PermanentActivityException("Kafka publish rejected: " + failure.getClass().getSimpleName());
                }
            }

            @Override
            public JsonNode destinationStatus() throws Exception {
                var adminConfig = new Properties();
                for (String key : java.util.List.of("bootstrap.servers", "security.protocol", "sasl.mechanism", "sasl.jaas.config", SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG,
                        SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG)) {
                    if (config.containsKey(key)) adminConfig.put(key, config.get(key));
                }
                adminConfig.put("request.timeout.ms", "1200");
                adminConfig.put("default.api.timeout.ms", "1500");
                Admin admin = Admin.create(adminConfig);
                try {
                    var description = admin.describeTopics(java.util.List.of(topic), new DescribeTopicsOptions().timeoutMs(1500))
                            .topicNameValues().get(topic).get(1700, TimeUnit.MILLISECONDS);
                    return JSON.objectNode().put("status", "UP").put("partitions", description.partitions().size());
                } catch (ExecutionException failure) {
                    if (failure.getCause() instanceof UnknownTopicOrPartitionException) {
                        return JSON.objectNode().put("status", "NOT_FOUND");
                    }
                    throw failure;
                } finally {
                    admin.close(Duration.ZERO);
                }
            }

            @Override
            public synchronized void close() {
                if (producer != null) {
                    producer.close(Duration.ofSeconds(3));
                }
            }
        };
    }
}
