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
public class DataBackup extends BaseKeyDTO {
    /**
     * 任务名称
     */
    private String taskName;

    /**
     * 备份类型
     */
    private Integer type;

    /**
     * 当前执行的进度
     */
    private Integer progress;

    /**
     * 预计执行时间
     */
    private String planRunTime;

    /**
     * 备注
     */
    private String remark;

    /**
     * 状态
     */
    private String status;

    /**
     * 节点IP_port_uuid
     */
    private String nodeIp;

    /**
     * 版本，用来恢复
     */
    private String backupVersion;

    /**
     * 备份路径
     */
    private String backupPath;

    private String errorMessage;

    /**
     * 创建时间
     */
    private String createTime;

    /**
     * 更新时间
     */
    private String updateTime;

    public long createTimeAsLong(){
        return Long.parseLong(createTime);
    }
}
