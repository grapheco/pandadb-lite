package org.grapheco.pandadb.server.web.model.warnlog;

import lombok.Data;

/**
 * @author tmf
 * @description:
 * @date 2024-09-23
 */
@Data
public class WarnLogDTO {
    /**
     * 开始时间
     */
    private String startTime;

    /**
     * 结束时间
     */
    private String endTime;

    /**
     * 告警级别
     */
    private String warnLevel;
}
