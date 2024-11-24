package org.grapheco.pandadb.server.web.model.operation;

import lombok.Data;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@Data
public class OperationLogDTO {
    private String startTime;

    private String endTime;

    private String operationType;

    private String userName;
}
