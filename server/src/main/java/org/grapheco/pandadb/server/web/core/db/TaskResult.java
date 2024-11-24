package org.grapheco.pandadb.server.web.core.db;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * @author tmf
 * @description:
 * @date 2024-10-18
 */
@AllArgsConstructor
@Data
@NoArgsConstructor
public class TaskResult {
    private boolean success;

    private String errorMessage = "";

    private String backupPath;

    private String version;
}
