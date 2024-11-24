package org.grapheco.pandadb.server.web.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */

@AllArgsConstructor
@Getter
public enum LoginTypeEnum {
    LOGIN("login", "登录"),
    LOGOUT("logout", "登出");

    private final String type;
    private final String desc;
}
