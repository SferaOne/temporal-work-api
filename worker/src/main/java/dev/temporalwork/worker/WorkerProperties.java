package dev.temporalwork.worker;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("worker")
record WorkerProperties(
        @DefaultValue("0.1.0") String version,
        @DefaultValue("") String manifest,
        @DefaultValue("") String allowedPluginSha256,
        @DefaultValue Activity activity,
        @DefaultValue Task task,
        @DefaultValue Scenario scenario,
        @DefaultValue Load load,
        @DefaultValue Log log,
        @DefaultValue Health health,
        @DefaultValue ReleaseFiles release) {

    record Activity(@DefaultValue("") String library, @DefaultValue Catalog catalog) {}
    record Catalog(@DefaultValue("") String url, @DefaultValue("") String lock) {}
    record Task(@DefaultValue("") String queue) {}
    record Scenario(@DefaultValue("") String zip, @DefaultValue("") String stateDir) {}
    record Load(@DefaultValue("") String token) {}
    record Log(@DefaultValue("info") String level) {}
    record Health(@DefaultValue("") String file) {}
    record ReleaseFiles(@DefaultValue(".") String root) {}
}
