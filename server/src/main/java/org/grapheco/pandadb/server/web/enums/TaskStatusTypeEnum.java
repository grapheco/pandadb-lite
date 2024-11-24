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
public enum TaskStatusTypeEnum {
    ON("on", "启用"),
    OFF("off", "关闭"),
    ;
    private final String value;

    private final String description;
}
