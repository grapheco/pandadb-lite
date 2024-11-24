package org.grapheco.pandadb.server.web.model.query;

import lombok.Data;
import org.json.JSONArray;

/**
 * @author tmf
 * @description:
 * @date 2024-11-20
 */
@Data
public class QueryResult {
    private String query;
    private String queryId;

    private JSONArray response;

    private String error;
}
