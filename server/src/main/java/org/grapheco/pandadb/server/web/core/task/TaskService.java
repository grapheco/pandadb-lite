package org.grapheco.pandadb.server.web.core.task;

import org.grapheco.pandadb.server.web.core.db.DBService;

import java.util.concurrent.ScheduledFuture;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */
public interface TaskService {
    ScheduledFuture<?> start(DBService db);
}
