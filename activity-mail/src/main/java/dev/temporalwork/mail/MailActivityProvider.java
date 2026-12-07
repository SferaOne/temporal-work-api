package dev.temporalwork.mail;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.temporalwork.plugin.ActivityHandler;
import dev.temporalwork.plugin.ActivityProvider;
import dev.temporalwork.plugin.ActivityRequest;
import dev.temporalwork.plugin.ActivityServices;
import jakarta.activation.DataHandler;
import jakarta.mail.Message;
import jakarta.mail.MessagingException;
import jakarta.mail.Session;
import jakarta.mail.Transport;
import jakarta.mail.internet.InternetAddress;
import jakarta.mail.internet.MimeBodyPart;
import jakarta.mail.internet.MimeMessage;
import jakarta.mail.internet.MimeMultipart;
import jakarta.mail.util.ByteArrayDataSource;
import org.pf4j.Extension;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.function.UnaryOperator;

import static dev.temporalwork.plugin.JsonValues.*;

@Extension
public final class MailActivityProvider implements ActivityProvider {
    private static final Pattern EXPRESSION = Pattern.compile("\\{\\{\\s*(ctx\\.[a-zA-Z0-9_.-]+)\\s*}}");
    private static final Set<String> TRANSPORT_FIELDS = Set.of(
            "delivery", "host", "port", "timeout-ms", "security", "username", "password", "username-env", "password-env");

    @Override
    public String kind() {
        return "mail";
    }

    @Override
    public ActivityHandler create(ObjectNode definition, ActivityServices services) throws Exception {
        boolean localTransport = definition.has("transport");
        if (localTransport && definition.has("connection")) {
            throw new IllegalArgumentException("Mail transport and legacy connection are mutually exclusive");
        }
        ObjectNode connection = localTransport ? optionalObject(definition, "transport")
                : services.connection(requiredText(definition, "connection"));
        if (localTransport && connection.properties().stream().anyMatch(entry -> !TRANSPORT_FIELDS.contains(entry.getKey()))) {
            throw new IllegalArgumentException("Mail transport accepts SMTP settings only");
        }
        String delivery = requiredText(connection, "delivery");
        var inline = definition.has("message") ? optionalObject(definition, "message").deepCopy() : null;
        if (inline != null && definition.has("message-transform")) {
            throw new IllegalArgumentException("Configure message or message-transform");
        }
        if (!localTransport && inline == null && !definition.has("message-transform")) {
            throw new IllegalArgumentException("Configure message or message-transform");
        }
        if (inline != null) {
            requiredText(inline, "subject");
            if (!inline.path("text").isTextual()) throw new IllegalArgumentException("message.text must be a string");
        }
        InternetAddress defaultFrom = !localTransport && (connection.has("from") || connection.has("from-env"))
                && (inline == null || !inline.has("from"))
                ? new InternetAddress(setting(connection, "from", services), true) : null;
        InternetAddress[] defaultRecipients = !localTransport && (connection.has("to") || connection.has("to-env"))
                && (inline == null || !inline.has("to"))
                ? recipients(JSON.textNode(setting(connection, "to", services))) : null;
        boolean smtp = switch (delivery) {
            case "smtp" -> true;
            case "file" -> false;
            default -> throw new IllegalArgumentException("Mail delivery must be smtp or file");
        };

        String account = smtp ? text(definition, "account", text(connection, "account", null)) : null;
        ObjectNode credential = account == null ? null : services.credentials(account);
        String username = credential != null ? requiredText(credential, "username") : smtp ? text(connection, "username", null) : null;
        String smtpPassword = credential != null ? requiredText(credential, "password") : smtp ? text(connection, "password", null) : null;
        String userVariable = smtp && account == null ? environmentName(connection, "username-env") : null;
        String passwordVariable = smtp && account == null ? environmentName(connection, "password-env") : null;
        if ((username == null) != (smtpPassword == null) || (username != null && (userVariable != null || passwordVariable != null))) {
            throw new IllegalArgumentException("Specify SMTP username and password together");
        }
        if ((userVariable == null) != (passwordVariable == null)) {
            throw new IllegalArgumentException("SMTP username-env and password-env must be supplied together");
        }
        String host = smtp ? requiredText(connection, "host") : "";
        String security = text(connection, "security", "starttls");
        if (smtp && !security.equals("starttls") && !security.equals("tls") && !security.equals("none")) {
            throw new IllegalArgumentException("SMTP security must be starttls, tls or none");
        }
        if (smtp && (username != null || userVariable != null) && security.equals("none")) {
            throw new IllegalArgumentException("SMTP authentication requires TLS");
        }
        int port = integer(connection, "port", security.equals("tls") ? 465 : 587, 1);
        if (port > 65_535) {
            throw new IllegalArgumentException("Invalid SMTP port");
        }

        int timeout = integer(connection, "timeout-ms", 10_000, 1);
        Properties properties = new Properties();
        properties.setProperty("mail.smtp.connectiontimeout", String.valueOf(timeout));
        properties.setProperty("mail.smtp.timeout", String.valueOf(timeout));
        properties.setProperty("mail.smtp.writetimeout", String.valueOf(timeout));
        properties.setProperty("mail.smtp.auth", Boolean.toString(username != null || userVariable != null));
        properties.setProperty("mail.smtp.starttls.enable", Boolean.toString(security.equals("starttls")));
        properties.setProperty("mail.smtp.starttls.required", Boolean.toString(security.equals("starttls")));
        properties.setProperty("mail.smtp.ssl.enable", Boolean.toString(security.equals("tls")));
        properties.setProperty("mail.smtp.ssl.checkserveridentity", "true");

        Session session = Session.getInstance(properties);
        UnaryOperator<JsonNode> transform = definition.has("message-transform")
                ? services.transform(requiredText(definition, "message-transform")) : null;
        return new ActivityHandler() {
            @Override
            public boolean acceptsRequestConfig() {
                return localTransport;
            }

            @Override
            public JsonNode execute(ActivityRequest request) throws Exception {
                ObjectNode context = request.context();
                ObjectNode values = transform != null ? object(transform.apply(context), "mail message").deepCopy()
                        : inline != null ? resolveMessage(inline, context) : JSON.objectNode();
                if (request.config() != null) {
                    var config = request.config();
                    if (config.size() != 1 || !config.has("message")) {
                        throw new IllegalArgumentException("Mail Activity input accepts only config.message");
                    }
                    var inputs = optionalObject(config, "message");
                    if (inputs.properties().stream().anyMatch(field ->
                            !Set.of("from", "to", "subject", "text", "attachments").contains(field.getKey()))) {
                        throw new IllegalArgumentException("Mail input accepts from, to, subject, text and attachments");
                    }
                    values.setAll(resolveMessage(inputs, context));
                }
                String subject = requiredText(values, "subject");
                if (subject.indexOf('\r') >= 0 || subject.indexOf('\n') >= 0) {
                    throw new IllegalArgumentException("Mail subject must fit on one line");
                }
                JsonNode textNode = values.path("text");
                if (!textNode.isTextual()) {
                    throw new IllegalArgumentException("mail message.text must be a string");
                }
                MimeMessage message = new MimeMessage(session);
                message.setFrom(defaultFrom == null
                        ? new InternetAddress(requiredText(values, "from"), true) : defaultFrom);
                message.setRecipients(Message.RecipientType.TO,
                        defaultRecipients == null ? recipients(values.path("to")) : defaultRecipients);
                message.setSubject(subject, StandardCharsets.UTF_8.name());
                setBody(message, textNode.textValue(), optionalArray(values, "attachments"), request, services);
                message.saveChanges();
                String id = UUID.nameUUIDFromBytes(request.eventId().getBytes(StandardCharsets.UTF_8)).toString();
                message.setHeader("Message-ID", "<" + id + "@temporal.local>");

                ObjectNode result = JSON.objectNode().put("message_id", message.getMessageID()).put("status", "OK");
                boolean sent = false;
                if (smtp) {
                    String user = userVariable == null ? username : services.environmentVariable(userVariable);
                    String password = passwordVariable == null ? smtpPassword : services.environmentVariable(passwordVariable);
                    try (Transport transport = session.getTransport("smtp")) {
                        transport.connect(host, port, user, password);
                        transport.sendMessage(message, message.getAllRecipients());
                        sent = true;
                    } catch (MessagingException failure) {
                        if (!sent) {
                            result.put("status", "SAVED");
                        }
                    }
                }
                if (!sent) {
                    ByteArrayOutputStream content = new ByteArrayOutputStream();
                    message.writeTo(content);
                    result.set("message_file", services.saveArtifact(request, id + ".eml", "message/rfc822",
                            content.toByteArray()));
                }
                return result;
            }
        };
    }

    private static ObjectNode resolveMessage(ObjectNode template, ObjectNode context) {
        ObjectNode resolved = object(resolve(template, context), "message");
        for (String field : new String[]{"subject", "text"}) {
            JsonNode value = resolved.path(field);
            if (value.isTextual() && !template.path(field).asText().startsWith("ctx.")) {
                resolved.put(field, EXPRESSION.matcher(value.textValue()).replaceAll(match -> Matcher.quoteReplacement(
                        scalarText(resolve(JSON.textNode(match.group(1)), context), field))));
            }
        }
        return resolved;
    }

    private static InternetAddress[] recipients(JsonNode value) throws MessagingException {
        var addresses = new java.util.ArrayList<InternetAddress>();
        if (value.isTextual()) {
            addresses.addAll(java.util.List.of(InternetAddress.parse(value.textValue(), true)));
        } else {
            for (JsonNode address : array(value, "message.to")) {
                if (!address.isTextual()) throw new IllegalArgumentException("message.to addresses must be strings");
                addresses.addAll(java.util.List.of(InternetAddress.parse(address.textValue(), true)));
            }
        }
        if (addresses.isEmpty()) throw new IllegalArgumentException("Mail needs at least one recipient");
        return addresses.toArray(InternetAddress[]::new);
    }

    private static void setBody(MimeMessage message, String text, JsonNode attachments, ActivityRequest request,
                                ActivityServices services) throws Exception {
        if (attachments.isEmpty()) {
            message.setText(text, StandardCharsets.UTF_8.name());
            return;
        }
        MimeMultipart multipart = new MimeMultipart();
        MimeBodyPart body = new MimeBodyPart();
        body.setText(text, StandardCharsets.UTF_8.name());
        multipart.addBodyPart(body);
        for (JsonNode file : attachments) {
            MimeBodyPart attachment = new MimeBodyPart();
            byte[] contents = services.readArtifact(request, file);
            attachment.setDataHandler(new DataHandler(
                    new ByteArrayDataSource(contents, requiredText(file, "content_type"))));
            attachment.setFileName(requiredText(file, "name"));
            multipart.addBodyPart(attachment);
        }
        message.setContent(multipart);
    }

    private static String setting(ObjectNode connection, String key, ActivityServices services) {
        if (connection.has(key + "-env")) {
            if (connection.has(key)) {
                throw new IllegalArgumentException("Use " + key + " or " + key + "-env");
            }
            return services.environmentVariable(requiredText(connection, key + "-env"));
        }
        return requiredText(connection, key);
    }

    private static String environmentName(ObjectNode connection, String key) {
        if (!connection.has(key)) return null;
        String variable = requiredText(connection, key);
        if (!variable.matches("[A-Za-z_][A-Za-z0-9_]*")) {
            throw new IllegalArgumentException(key + " must be an environment variable name");
        }
        return variable;
    }
}
