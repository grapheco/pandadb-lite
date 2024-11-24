package org.grapheco.pandadb.server.web.utils;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * SSH连接
 * @author lzn
 * @date 2024-09-16
 */
@Getter
@AllArgsConstructor
public class SshConnection {
    private String username;

    private String password;

    private String hostname;
}