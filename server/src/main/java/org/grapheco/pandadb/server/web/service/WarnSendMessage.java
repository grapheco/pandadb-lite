package org.grapheco.pandadb.server.web.service;

/**
 * @author tmf
 * @description:
 * @date 2024-10-12
 */
public interface WarnSendMessage {
    boolean send(String time, String level, String message, String path);
}
