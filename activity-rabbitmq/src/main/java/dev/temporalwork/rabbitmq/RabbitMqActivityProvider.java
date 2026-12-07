package dev.temporalwork.rabbitmq;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import dev.temporalwork.plugin.ActivityHandler;
import dev.temporalwork.plugin.ActivityProvider;
import dev.temporalwork.plugin.ActivityRequest;
import dev.temporalwork.plugin.ActivityServices;
import dev.temporalwork.plugin.Publication;
import org.pf4j.Extension;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static dev.temporalwork.plugin.JsonValues.*;

@Extension
public final class RabbitMqActivityProvider implements ActivityProvider {
    @Override public String kind() { return "rabbitmq.publish"; }

    @Override
    public ActivityHandler create(ObjectNode definition, ActivityServices services) throws Exception {
        var settings = services.connection(requiredText(definition, "connection"));
        var factory = new ConnectionFactory();
        factory.setHost(requiredText(settings, "host"));
        boolean tls = settings.path("tls").asBoolean(false);
        int port = integer(settings, "port", tls ? 5671 : 5672, 1);
        if (port > 65535) throw new IllegalArgumentException("Invalid RabbitMQ port");
        factory.setPort(port);
        factory.setVirtualHost(text(settings, "virtual-host", "/"));
        int connectTimeout = integer(settings, "connect-timeout-ms", 5000, 1);
        factory.setConnectionTimeout(connectTimeout);
        factory.setHandshakeTimeout(connectTimeout);
        int heartbeat = integer(settings, "heartbeat-seconds", 60, 0);
        if (heartbeat > 65535) throw new IllegalArgumentException("Invalid RabbitMQ heartbeat");
        factory.setRequestedHeartbeat(heartbeat);
        factory.setAutomaticRecoveryEnabled(false);
        if (tls) {
            factory.useSslProtocol(SSLContext.getDefault());
            factory.enableHostnameVerification();
        }
        if (settings.has("username-env") != settings.has("password-env")) {
            throw new IllegalArgumentException("RabbitMQ username-env and password-env are required together");
        }
        if (settings.has("username-env")) {
            factory.setUsername(services.environmentVariable(requiredText(settings, "username-env")));
            factory.setPassword(services.environmentVariable(requiredText(settings, "password-env")));
        }

        String exchange = definition.path("exchange").asText("");
        var routingKey = JSON.textNode(requiredText(definition, "routing-key"));
        int timeout = integer(definition, "publish-timeout-ms", 5000, 1);
        boolean persistent = definition.path("persistent").asBoolean(true);
        var publication = new Publication(definition, services);

        return new ActivityHandler() {
            private Connection connection;

            private synchronized Connection client() throws IOException, TimeoutException {
                if (connection == null || !connection.isOpen()) connection = factory.newConnection("temporal-rabbitmq");
                return connection;
            }

            @Override
            public JsonNode execute(ActivityRequest request) throws Exception {
                var message = publication.resolveMessage(request);
                String route = scalarText(resolve(routingKey, request.context()), "routing-key");
                try (var channel = client().createChannel()) {
                    if (channel == null) throw new IOException("RabbitMQ channel limit reached");
                    var returned = new AtomicBoolean();
                    channel.addReturnListener(reply -> returned.set(true));
                    channel.confirmSelect();
                    var properties = new AMQP.BasicProperties.Builder().contentType("application/json")
                            .deliveryMode(persistent ? 2 : 1).messageId(message.eventId())
                            .headers(new LinkedHashMap<>(message.headers())).build();
                    channel.basicPublish(exchange, route, true, properties, message.json().getBytes(StandardCharsets.UTF_8));
                    channel.waitForConfirmsOrDie(timeout);
                    if (returned.get()) throw new IOException("RabbitMQ could not route the message");
                    return publication.result(JSON.objectNode().put("event_id", message.eventId())
                            .put("exchange", exchange).put("routing_key", route));
                }
            }

            @Override public synchronized void close() throws IOException {
                if (connection != null && connection.isOpen()) connection.close(2000);
            }
        };
    }
}
