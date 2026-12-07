package dev.temporalwork.worker;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.MethodDescriptorProto;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import dev.temporalwork.plugin.ActivityRequest;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ServerCalls;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static dev.temporalwork.plugin.JsonValues.JSON;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class ProtocolPluginsIT {
    private static final String VERSION = System.getProperty("release.version");

    @TempDir
    Path directory;

    @Test
    void loadsUnaryGrpcPluginAndCallsServer() throws Exception {
        FileDescriptorProto proto = descriptor();
        FileDescriptor file = FileDescriptor.buildFrom(proto, new FileDescriptor[0]);
        var message = file.findMessageTypeByName("EchoMessage");
        var field = message.findFieldByName("value");
        var marshaller = ProtoUtils.marshaller(DynamicMessage.getDefaultInstance(message));
        MethodDescriptor<DynamicMessage, DynamicMessage> method = MethodDescriptor
                .<DynamicMessage, DynamicMessage>newBuilder().setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName("test.Echo/Send").setRequestMarshaller(marshaller)
                .setResponseMarshaller(marshaller).build();
        Server server = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
                .addService(ServerServiceDefinition.builder("test.Echo").addMethod(method,
                        ServerCalls.asyncUnaryCall((request, observer) -> {
                            observer.onNext(DynamicMessage.newBuilder(message)
                                    .setField(field, "echo " + request.getField(field)).build());
                            observer.onCompleted();
                        })).build()).build().start();
        try {
            Files.write(directory.resolve("echo.pb"), FileDescriptorSet.newBuilder().addFile(proto).build().toByteArray());
            ObjectNode release = JSON.objectNode().put("task-queue", "plugins-test");
            addPlugin(release, "activity-grpc");
            release.putObject("connections").putObject("grpc")
                    .put("target", "127.0.0.1:" + server.getPort()).put("plaintext", true);
            release.putObject("bindings").put("Echo", "echo@1");
            ObjectNode operation = release.putObject("catalog").putObject("echo@1")
                    .put("plugin", "activity-grpc").put("kind", "grpc")
                    .put("connection", "grpc").put("descriptor-set", "echo.pb")
                    .put("service", "test.Echo").put("method", "Send").put("result-key", "echo");
            operation.putObject("request").put("value", "ctx.message");

            try (PluginRegistry registry = loadRelease(release)) {
                JsonNode result = registry.handler("Echo").execute(new ActivityRequest(
                        JSON.objectNode().put("message", "worker"), "workflow", "run", "activity"));
                assertEquals("echo worker", result.at("/echo/value").asText());
            }
        } finally {
            server.shutdownNow().awaitTermination(3, TimeUnit.SECONDS);
        }
    }

    @Test
    void loadsOutboundBrokerPluginsWithoutOpeningConnectionsDuringValidation() throws Exception {
        ObjectNode release = JSON.objectNode().put("task-queue", "publish-test");
        addPlugin(release, "activity-kafka");
        addPlugin(release, "activity-nats");
        ObjectNode connections = release.putObject("connections");
        connections.putObject("kafka").put("bootstrap-servers", "127.0.0.1:9092");
        connections.putObject("nats").put("servers", "nats://127.0.0.1:4222");
        release.putObject("bindings").put("PublishToKafka", "kafka@1").put("PublishToNats", "nats@1");
        ObjectNode catalog = release.putObject("catalog");
        catalog.putObject("kafka@1").put("plugin", "activity-kafka").put("kind", "kafka.publish")
                .put("connection", "kafka").put("topic", "test").put("payload", "ctx.data");
        catalog.putObject("nats@1").put("plugin", "activity-nats").put("kind", "nats.publish")
                .put("connection", "nats").put("subject", "test").put("payload", "ctx.data");
        try (PluginRegistry registry = loadRelease(release)) {
            assertNotNull(registry.handler("PublishToKafka"));
            assertNotNull(registry.handler("PublishToNats"));
        }
    }

    private PluginRegistry loadRelease(ObjectNode release) throws Exception {
        Path config = Files.writeString(directory.resolve("release.yaml"), release.toString());
        return PluginRegistry.open(Release.read(config), VERSION);
    }

    private void addPlugin(ObjectNode release, String module) throws Exception {
        String artifact = module + "-" + VERSION + ".jar";
        Path jar = Files.copy(Path.of("..", module, "build", "libs", artifact), directory.resolve(artifact));
        var plugins = release.has("plugins") ? release.withArray("plugins") : release.putArray("plugins");
        plugins.addObject().put("id", module).put("version", VERSION).put("jar", artifact)
                .put("sha256", PluginRegistry.digest(jar));
    }

    private static FileDescriptorProto descriptor() {
        return FileDescriptorProto.newBuilder().setName("echo.proto").setPackage("test").setSyntax("proto3")
                .addMessageType(DescriptorProto.newBuilder().setName("EchoMessage").addField(
                        FieldDescriptorProto.newBuilder().setName("value").setNumber(1)
                                .setType(FieldDescriptorProto.Type.TYPE_STRING)))
                .addService(ServiceDescriptorProto.newBuilder().setName("Echo").addMethod(
                        MethodDescriptorProto.newBuilder().setName("Send").setInputType(".test.EchoMessage")
                                .setOutputType(".test.EchoMessage"))).build();
    }
}
