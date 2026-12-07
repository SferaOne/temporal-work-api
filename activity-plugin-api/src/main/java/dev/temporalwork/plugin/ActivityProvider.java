package dev.temporalwork.plugin;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.pf4j.ExtensionPoint;

/** A PF4J extension that creates activity handlers from a release definition. */
public interface ActivityProvider extends ExtensionPoint {
    String kind();

    ActivityHandler create(ObjectNode definition, ActivityServices services) throws Exception;
}
