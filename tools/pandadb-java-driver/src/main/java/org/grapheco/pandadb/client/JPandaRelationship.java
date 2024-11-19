package org.grapheco.pandadb.client;

import java.util.Map;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

public class JPandaRelationship {
    private final long relId;
    private final long startId;
    private final long endId;
    private final String relType;
    private final Map<String, Object> properties;

    public JPandaRelationship(long relId, long startId, long endId, String relType, Map<String, Object> properties) {
        this.relId = relId;
        this.startId = startId;
        this.endId = endId;
        this.relType = relType;
        this.properties = properties;
    }

    public List<String> keys(){
        return properties.keySet().stream()
                .map(String::new)
                .collect(Collectors.toList());
    }
    public Optional<Object> getProperty(String name) {
        return Optional.ofNullable(properties.get(name));
    }

    public long getRelId() {
        return relId;
    }

    public long getStartId() {
        return startId;
    }

    public long getEndId() {
        return endId;
    }

    public String getRelType() {
        return relType;
    }

    public Map<String, Object> getProperties() {
        return properties;
    }

    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("{<id>:").append(relId);
        sb.append(", from:").append(startId);
        sb.append(", to:").append(endId);
        sb.append(", relType:[").append(relType).append("]");
        sb.append(", properties:{");
        boolean isFirst = true;
        for (Map.Entry<String, Object> kv : properties.entrySet()) {
            if (!isFirst) {
                sb.append(",");
            }
            isFirst = false;

            sb.append(kv.getKey()).append(":");
            if (kv.getValue() == null) {
                sb.append("null");
            } else {
                sb.append(kv.getValue());
            }
        }
        sb.append("}}");
        return sb.toString();
    }
}
