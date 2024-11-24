package org.grapheco.pandadb.server.web.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * @author tmf
 * @description:
 * @date 2024-10-11
 */
@Getter
@AllArgsConstructor
public enum WarnSendTypeEnum {
    EMAIL("email", "邮箱"),
    PHONE("phone", "电话")

    ;
    private final String value;

    private final String description;

}
