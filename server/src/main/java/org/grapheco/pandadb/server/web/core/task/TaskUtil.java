package org.grapheco.pandadb.server.web.core.task;

import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.ServiceException;
import org.reflections.Reflections;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;

import static org.grapheco.pandadb.server.web.core.task.TaskConstant.TASK_PACKAGE_PATH;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */
public class TaskUtil {
    public static Map<String , ScheduledFuture<?>> TASKS_MAP = new HashMap<>();

    public static void addTask(String taskName , ScheduledFuture<?> task) {
        if(task == null) return;

        if (TASKS_MAP.containsKey(taskName)) {
            throw new ServiceException("定时任务已存在");
        }

        TASKS_MAP.putIfAbsent(taskName, task);
    }

    public static void removeTask(String taskName, boolean mayInterruptIfRunning) {
        Optional.ofNullable(TASKS_MAP.get(taskName))
                        .ifPresent(task -> {
                            task.cancel(mayInterruptIfRunning);
                            TASKS_MAP.remove(taskName);
                        });
    }

    public static ScheduledFuture<?> getTask(String taskName) {
        return TASKS_MAP.get(taskName);
    }

    public boolean isCancelled(String taskName) {
        return getTask(taskName).isCancelled();
    }

    public boolean isDone(String taskName) {
        return getTask(taskName).isDone();
    }

    public static void init(DBService db){
        String taskPath = TASK_PACKAGE_PATH;

        Reflections reflections = new Reflections(taskPath);
        Set<Class<? extends TaskService>> subTypesOf = reflections.getSubTypesOf(TaskService.class);

        for (Class<? extends TaskService> clazz : subTypesOf) {
            BaseTask taskAnnotation = clazz.getAnnotation(BaseTask.class);

            if(taskAnnotation != null){
                String taskName = taskAnnotation.value();

                try {
                    TaskService taskService = clazz.getDeclaredConstructor().newInstance();
                    ScheduledFuture<?> task = taskService.start(db);
                    addTask(taskName, task);
                }catch (Exception e){
                    e.printStackTrace();
                    throw new RuntimeException(e);
                }

            }
        }
    }
}
