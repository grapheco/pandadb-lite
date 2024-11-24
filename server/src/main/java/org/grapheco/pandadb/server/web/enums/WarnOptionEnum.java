package org.grapheco.pandadb.server.web.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * @description:
 * @author tmf
 * @date 2024-10-11
 *
 *
 */
@Getter
@AllArgsConstructor
public enum WarnOptionEnum {
    SYSTEM_CPU("0", "系统CPU"),
    SYSTEM_MEMORY("1", "系统内存"),
    SYSTEM_DISK("2", "系统磁盘"),

    DATABASE_READ("3", "数据库读取速率"),
    DATABASE_WRITE("4", "数据库写入速率")
    ;
    private final String value;

    private final String description;

}
