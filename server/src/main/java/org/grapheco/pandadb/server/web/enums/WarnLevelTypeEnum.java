package org.grapheco.pandadb.server.web.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */
@Getter
@AllArgsConstructor
public enum WarnLevelTypeEnum {
    BADLY("badly", "严重"),
    NORMAL("normal", "一般");

    private final String value;

    private final String description;
}
