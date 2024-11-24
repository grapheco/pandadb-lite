package org.grapheco.pandadb.server.web.model.operation;

import lombok.Data;
import lombok.EqualsAndHashCode;
import org.grapheco.pandadb.server.web.core.request.BaseKeyDTO;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@EqualsAndHashCode(callSuper = true)
@Data
public class OperationLog extends BaseKeyDTO {
    private String operationTime;

    private String userName;

    private String operationType;

    private String operationContent;

    private String ipAddress;

    public long getOperationTimeAsLong(){
        return Long.parseLong(operationTime);
    }
}
