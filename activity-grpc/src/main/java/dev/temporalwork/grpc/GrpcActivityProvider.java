package dev.temporalwork.grpc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.ServiceDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.util.JsonFormat;
import dev.temporalwork.plugin.ActivityHandler;
import dev.temporalwork.plugin.ActivityProvider;
import dev.temporalwork.plugin.ActivityRequest;
import dev.temporalwork.plugin.ActivityServices;
import dev.temporalwork.plugin.PermanentActivityException;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.MethodDescriptor;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ClientCalls;
import org.pf4j.Extension;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static dev.temporalwork.plugin.JsonValues.*;

@Extension
public final class GrpcActivityProvider implements ActivityProvider {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public String kind() {
        return "grpc";
    }

    @Override
    public ActivityHandler create(ObjectNode definition, ActivityServices services) throws Exception {
        ObjectNode connection = services.connection(requiredText(definition, "connection"));
        FileDescriptorSet set = FileDescriptorSet.parseFrom(
                services.resource(requiredText(definition, "descriptor-set")));
        String serviceName = requiredText(definition, "service");
        String methodName = requiredText(definition, "method");
        ServiceDescriptor service = findService(set, serviceName);
        var protoMethod = service.findMethodByName(methodName);
        if (protoMethod == null || protoMethod.isClientStreaming() || protoMethod.isServerStreaming()) {
            throw new IllegalArgumentException("Expected unary method " + serviceName + "/" + methodName);
        }

        DynamicMessage requestType = DynamicMessage.getDefaultInstance(protoMethod.getInputType());
        DynamicMessage responseType = DynamicMessage.getDefaultInstance(protoMethod.getOutputType());
        MethodDescriptor<DynamicMessage, DynamicMessage> method = MethodDescriptor
                .<DynamicMessage, DynamicMessage>newBuilder()
                .setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(MethodDescriptor.generateFullMethodName(serviceName, methodName))
                .setRequestMarshaller(ProtoUtils.marshaller(requestType))
                .setResponseMarshaller(ProtoUtils.marshaller(responseType))
                .build();

        JsonNode template = definition.has("request") ? definition.path("request").deepCopy() : JSON.textNode("ctx.data");
        String requestSchema = text(definition, "request-schema", null);
        String responseSchema = text(definition, "response-schema", null);
        if (requestSchema != null) {
            services.requireSchema(requestSchema);
        }
        if (responseSchema != null) {
            services.requireSchema(responseSchema);
        }
        int deadline = integer(definition, "deadline-ms", 5_000, 1);
        String resultKey = text(definition, "result-key", null);

        var typeRegistry = JsonFormat.TypeRegistry.newBuilder()
                .add(protoMethod.getInputType()).add(protoMethod.getOutputType()).build();
        JsonFormat.Parser parser = JsonFormat.parser().usingTypeRegistry(typeRegistry);
        JsonFormat.Printer printer = JsonFormat.printer().usingTypeRegistry(typeRegistry)
                .omittingInsignificantWhitespace();

        ManagedChannelBuilder<?> builder = ManagedChannelBuilder.forTarget(requiredText(connection, "target"));
        if (connection.path("plaintext").asBoolean(false)) {
            builder.usePlaintext();
        } else {
            builder.useTransportSecurity();
        }
        ManagedChannel channel = builder.build();

        return new ActivityHandler() {
            @Override
            public JsonNode execute(ActivityRequest supplied) throws Exception {
                JsonNode input = resolve(template, supplied.context());
                if (requestSchema != null) {
                    services.validate(requestSchema, input);
                }
                DynamicMessage.Builder request = requestType.newBuilderForType();
                try {
                    parser.merge(input.toString(), request);
                } catch (InvalidProtocolBufferException failure) {
                    throw new PermanentActivityException("Invalid protobuf request", failure);
                }

                DynamicMessage reply;
                try {
                    reply = ClientCalls.blockingUnaryCall(channel, method,
                            CallOptions.DEFAULT.withDeadlineAfter(deadline, TimeUnit.MILLISECONDS), request.build());
                } catch (StatusRuntimeException failure) {
                    switch (failure.getStatus().getCode()) {
                        case INVALID_ARGUMENT, NOT_FOUND, ALREADY_EXISTS, PERMISSION_DENIED,
                             FAILED_PRECONDITION, OUT_OF_RANGE, UNIMPLEMENTED, UNAUTHENTICATED ->
                                throw new PermanentActivityException("gRPC call rejected: " + failure.getStatus().getCode());
                        default -> throw failure;
                    }
                }
                JsonNode result = MAPPER.readTree(printer.print(reply));
                if (responseSchema != null) {
                    services.validate(responseSchema, result);
                }
                return wrap(result, resultKey);
            }

            @Override
            public void close() throws InterruptedException {
                channel.shutdown();
                if (!channel.awaitTermination(2, TimeUnit.SECONDS)) {
                    channel.shutdownNow();
                }
            }
        };
    }

    private static ServiceDescriptor findService(FileDescriptorSet set, String name) throws DescriptorValidationException {
        Map<String, FileDescriptorProto> pending = new LinkedHashMap<>();
        for (FileDescriptorProto proto : set.getFileList()) {
            pending.put(proto.getName(), proto);
        }
        Map<String, FileDescriptor> built = new LinkedHashMap<>();
        while (!pending.isEmpty()) {
            int count = pending.size();
            var entries = pending.values().iterator();
            while (entries.hasNext()) {
                FileDescriptorProto proto = entries.next();
                if (!built.keySet().containsAll(proto.getDependencyList())) {
                    continue;
                }
                FileDescriptor[] dependencies = proto.getDependencyList().stream().map(built::get)
                        .toArray(FileDescriptor[]::new);
                FileDescriptor file = FileDescriptor.buildFrom(proto, dependencies);
                for (ServiceDescriptor service : file.getServices()) {
                    if (service.getFullName().equals(name)) {
                        return service;
                    }
                }
                built.put(proto.getName(), file);
                entries.remove();
            }
            if (pending.size() == count) {
                throw new IllegalArgumentException("Descriptor set has unresolved imports. Generate it with --include_imports");
            }
        }
        throw new IllegalArgumentException("Service is missing from descriptor set: " + name);
    }
}
