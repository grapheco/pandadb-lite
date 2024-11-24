package org.grapheco.pandadb.server.web.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * @author tmf
 * @description:
 * @date 2024-10-11
 */
@AllArgsConstructor
@Getter
public enum DatabaseTaskStatusEnum {
    WAIT("wait", "等待运行"),
    RUNNING("running", "运行中"),
    FINISH("finish", "已完成"),
    ERROR("error", "失败"),
    STOP("stop", "已停止"),
    TIMEOUT("timeout", "已停止,超过预定时间"),
    RUNNING_STOP("runningStop", "已停止, 服务器宕机")
    ;
    private final String value;

    private final String description;
}
