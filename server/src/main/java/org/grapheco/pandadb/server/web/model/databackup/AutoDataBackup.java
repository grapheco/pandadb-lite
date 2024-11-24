package org.grapheco.pandadb.server.web.model.databackup;

import lombok.Data;
import lombok.EqualsAndHashCode;
import org.grapheco.pandadb.server.web.core.request.BaseKeyDTO;

/**
 * @author tmf
 * @description:
 * @date 2024-11-20
 */
@EqualsAndHashCode(callSuper = true)
@Data
public class AutoDataBackup extends BaseKeyDTO {
    /**
     * 任务名称
     */
    private String taskName;

    /**
     * cron表达式
     */
    private String cron;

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

    /**
     * 状态 0代表关闭，1代表开启
     */
    private Integer status;

    private String createTime;

    private String updateTime;

    public long createTimeAsLong(){
        return Long.parseLong(createTime);
    }
}
