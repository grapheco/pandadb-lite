package org.grapheco.pandadb.server.web.model.query;

import lombok.Data;

import java.util.List;
import java.util.HashMap;

/**
 * @author tmf
 * @description:
 * @date 2024-11-20
 */
@Data
public class QueryResult {
    private String query;
    private String queryId;

    private List<HashMap<String, Object>> response;

    private String error;
}
