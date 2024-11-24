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
public enum SystemStatusTypeEnum {
    ONLINE("online", "在线"),
    OFFLINE("offline","离线")

    ;
    private final String value;

    private final String description;
}
