package org.grapheco.pandadb.server.web.model.databackup;

import lombok.Data;
import lombok.EqualsAndHashCode;
import org.grapheco.pandadb.server.web.core.request.BaseKeyDTO;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */
@EqualsAndHashCode(callSuper = true)
@Data
public class DataBackupDTO extends BaseKeyDTO {
    /**
     * 任务名称
     */
    private String taskName;

    /**
     * 是否立即执行
     */
    private boolean executeImmediately;

    /**
     * 预计执行时间
     */
    private String planRunTime;

    /**
     * 备注
     */
    private String remark;

    /**
     * 节点IP_port_uuid
     */
    private String nodeIp;

    /**
     * 备份类型 0全量 / 1增量
     */
    private Integer type;

}
