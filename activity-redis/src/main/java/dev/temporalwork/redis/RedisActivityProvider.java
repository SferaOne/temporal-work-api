package dev.temporalwork.redis;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.plugin.ActivityHandler;
import dev.temporalwork.plugin.ActivityProvider;
import dev.temporalwork.plugin.ActivityRequest;
import dev.temporalwork.plugin.ActivityServices;
import dev.temporalwork.plugin.PermanentActivityException;
import org.pf4j.Extension;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisCluster;
import redis.clients.jedis.JedisPooled;
import redis.clients.jedis.UnifiedJedis;
import redis.clients.jedis.params.SetParams;

import javax.net.ssl.SSLParameters;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

import static dev.temporalwork.plugin.JsonValues.*;

@Extension
public final class RedisActivityProvider implements ActivityProvider {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override public String kind() { return "redis"; }

    @Override
    public ActivityHandler create(ObjectNode definition, ActivityServices services) {
        var connection = services.connection(requiredText(definition, "connection"));
        String mode = text(connection, "redis-mode", "standalone");
        Set<HostAndPort> nodes = Arrays.stream(requiredText(connection, "servers").split(",", -1))
                .map(String::strip).map(HostAndPort::from).collect(Collectors.toUnmodifiableSet());
        int database = integer(connection, "database", 0, 0);
        if (!(mode.equals("standalone") && nodes.size() == 1 || mode.equals("cluster") && database == 0)) {
            throw new IllegalArgumentException("Redis standalone needs one server and Redis Cluster requires database 0");
        }
        int timeout = integer(connection, "timeout-ms", 5000, 1);
        var config = DefaultJedisClientConfig.builder().connectionTimeoutMillis(timeout).socketTimeoutMillis(timeout)
                .database(database);
        if (connection.path("tls").asBoolean(false)) {
            var params = new SSLParameters();
            params.setEndpointIdentificationAlgorithm("HTTPS");
            config.ssl(true).sslParameters(params);
        }
        if (connection.has("username-env")) config.user(services.environmentVariable(requiredText(connection, "username-env")));
        if (connection.has("password-env")) config.password(services.environmentVariable(requiredText(connection, "password-env")));

        String command = requiredText(definition, "command");
        if (!Set.of("get", "set").contains(command)) throw new IllegalArgumentException("Redis command must be get or set");
        var keyTemplate = JSON.textNode(requiredText(definition, "key"));
        JsonNode valueTemplate = definition.path("value").deepCopy();
        if (command.equals("set") && valueTemplate.isMissingNode()) throw new IllegalArgumentException("Redis set requires value");
        int ttl = integer(definition, "ttl-seconds", 0, 0);
        String format = text(definition, "format", "json");
        if (!Set.of("json", "text").contains(format)) throw new IllegalArgumentException("Redis format must be json or text");
        String output = text(definition, "result-key", null);
        var clientConfig = config.build();

        return new ActivityHandler() {
            private UnifiedJedis client;

            private synchronized UnifiedJedis client() {
                if (client == null) {
                    client = mode.equals("cluster") ? new JedisCluster(nodes, clientConfig)
                            : new JedisPooled(nodes.iterator().next(), clientConfig);
                }
                return client;
            }

            @Override
            public JsonNode execute(ActivityRequest request) throws Exception {
                String key = scalarText(resolve(keyTemplate, request.context()), "key");
                if (key.isEmpty()) throw new PermanentActivityException("Redis key is empty");
                if (command.equals("set")) {
                    var value = resolve(valueTemplate, request.context());
                    String encoded = format.equals("text") ? scalarText(value, "value") : MAPPER.writeValueAsString(value);
                    if (ttl == 0) client().set(key, encoded);
                    else client().set(key, encoded, SetParams.setParams().ex(ttl));
                    return wrap(JSON.objectNode().put("stored", true), output);
                }
                String encoded = client().get(key);
                JsonNode value = encoded == null ? JSON.nullNode()
                        : format.equals("text") ? JSON.textNode(encoded) : MAPPER.readTree(encoded);
                var result = JSON.objectNode().put("found", encoded != null);
                result.set("value", value);
                return wrap(result, output);
            }

            @Override public synchronized void close() {
                if (client != null) client.close();
            }
        };
    }
}
