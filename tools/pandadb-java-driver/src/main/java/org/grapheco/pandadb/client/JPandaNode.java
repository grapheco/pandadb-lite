package org.grapheco.pandadb.client;

import java.util.*;
import java.util.stream.Collectors;

public class JPandaNode{
    private final long longId;
    private final List<String> labels;
    private final Map<String, Object> properties;

    public JPandaNode(long longId, List<String> labels, Map<String, Object> props) {
        this.longId = longId;
        this.labels = labels;
        this.properties = props.entrySet().stream().collect(Collectors.toMap(
                Map.Entry::getKey,
                Map.Entry::getValue
        ));
    }

    public Optional<Object> getProperty(String name) {
        return Optional.ofNullable(properties.get(name));
    }

    public Long getId() {
        return longId;
    }

    public Map<String, Object> getProperties() {
        return properties;
    }

    public List<String> getLabels() {
        return labels;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("{<id>:").append(longId).append(", labels:[");
        sb.append(String.join(",", labels.stream().map(Object::toString).collect(Collectors.toList())));
        sb.append("], properties:{");
        properties.forEach((key, value) -> {
            sb.append(key).append(": ");
            if (value == null) {
                sb.append("null");
            } else {
                sb.append(value);
            }
            sb.append(", ");
        });
        // Remove trailing comma and space
        if (sb.charAt(sb.length() - 2) == ',') {
            sb.setLength(sb.length() - 2);
        }
        sb.append("}}");
        return sb.toString();
    }

    public List<String> getKeys() {
        return properties.keySet().stream()
                .map(String::new)
                .collect(Collectors.toList());
    }
}