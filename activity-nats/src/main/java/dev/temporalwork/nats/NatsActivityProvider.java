package dev.temporalwork.nats;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.plugin.ActivityHandler;
import dev.temporalwork.plugin.ActivityProvider;
import dev.temporalwork.plugin.ActivityRequest;
import dev.temporalwork.plugin.ActivityServices;
import dev.temporalwork.plugin.Publication;
import io.nats.client.Connection;
import io.nats.client.JetStreamOptions;
import io.nats.client.Nats;
import io.nats.client.Options;
import io.nats.client.PublishOptions;
import io.nats.client.api.PublishAck;
import io.nats.client.impl.Headers;
import org.pf4j.Extension;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import static dev.temporalwork.plugin.JsonValues.*;

@Extension
public final class NatsActivityProvider implements ActivityProvider {
    @Override
    public String kind() {
        return "nats.publish";
    }

    @Override
    public ActivityHandler create(ObjectNode definition, ActivityServices services) {
        ObjectNode connection = services.connection(requiredText(definition, "connection"));
        String subject = requiredText(definition, "subject");
        String mode = text(definition, "mode", "jetstream");
        boolean jetStream = switch (mode) {
            case "jetstream" -> true;
            case "core" -> false;
            default -> throw new IllegalArgumentException("NATS mode must be core or jetstream");
        };
        Duration timeout = Duration.ofMillis(integer(definition, "publish-timeout-ms", 5_000, 1));
        Publication publication = new Publication(definition, services);

        Options.Builder builder = new Options.Builder()
                .servers(requiredText(connection, "servers").split("\\s*,\\s*"))
                .connectionTimeout(Duration.ofSeconds(integer(connection, "connect-timeout-seconds", 5, 1)));
        if (connection.has("token-env")) {
            builder.token(services.environmentVariable(requiredText(connection, "token-env")).toCharArray());
        }
        Options options = builder.build();
        JetStreamOptions streamOptions = JetStreamOptions.builder().requestTimeout(timeout).build();

        return new ActivityHandler() {
            private Connection client;

            private synchronized Connection client() throws IOException, InterruptedException {
                if (client == null) {
                    client = Nats.connect(options);
                }
                return client;
            }

            @Override
            public JsonNode execute(ActivityRequest request) throws Exception {
                Publication.Message message = publication.resolveMessage(request);
                Headers headers = new Headers();
                message.headers().forEach((name, value) -> {
                    if (!name.equalsIgnoreCase("Nats-Msg-Id")) {
                        headers.put(name, value);
                    }
                });
                byte[] data = message.json().getBytes(StandardCharsets.UTF_8);
                ObjectNode result = JSON.objectNode().put("event_id", message.eventId())
                        .put("subject", subject).put("mode", mode);
                Connection current = client();
                if (jetStream) {
                    PublishAck ack = current.jetStream(streamOptions).publish(subject, headers, data,
                            PublishOptions.builder().messageId(message.eventId()).build());
                    result.put("stream", ack.getStream()).put("sequence", ack.getSeqno())
                            .put("duplicate", ack.isDuplicate());
                } else {
                    current.publish(subject, headers, data);
                    current.flush(timeout);
                }
                return publication.result(result);
            }

            @Override
            public JsonNode destinationStatus() throws Exception {
                var probeOptions = new Options.Builder(options).noReconnect().connectionTimeout(Duration.ofMillis(1200)).build();
                var probeStream = JetStreamOptions.builder().requestTimeout(Duration.ofMillis(1200)).build();
                try (Connection probe = Nats.connect(probeOptions)) {
                    if (!jetStream) return JSON.objectNode().put("status", "UNVERIFIED").put("broker", "UP");
                    var streams = probe.jetStreamManagement(probeStream).getStreamNames(subject);
                    var answer = JSON.objectNode().put("status", streams.isEmpty() ? "NOT_FOUND" : "UP");
                    streams.forEach(answer.putArray("streams")::add);
                    return answer;
                }
            }

            @Override
            public synchronized void close() throws InterruptedException {
                if (client != null) {
                    client.close();
                }
            }
        };
    }
}
