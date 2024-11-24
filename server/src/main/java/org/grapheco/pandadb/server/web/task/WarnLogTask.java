package org.grapheco.pandadb.server.web.task;

import cn.hutool.json.JSONUtil;
import org.apache.log4j.Logger;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.task.BaseTask;
import org.grapheco.pandadb.server.web.core.task.TaskService;
import org.grapheco.pandadb.server.web.model.warnlog.WarnLog;
import org.grapheco.pandadb.server.web.request.warnparam.GetWarnParamSelectRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.task.BaseTask;
import org.grapheco.pandadb.server.web.core.task.TaskService;
import org.grapheco.pandadb.server.web.model.warnlog.WarnLog;
import org.grapheco.pandadb.server.web.service.WarnSendMessageFactory;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.task.BaseTask;
import org.grapheco.pandadb.server.web.core.task.TaskService;
import org.grapheco.pandadb.server.web.model.warnlog.WarnLog;
import org.grapheco.pandadb.server.web.request.warnparam.GetWarnParamSelectRequest;
import scala.Tuple2;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.*;
import java.util.stream.Collectors;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.WARN_LOG_CATALOG;
import static org.grapheco.pandadb.server.web.request.warnparam.GetWarnParamSelectRequest.WARN_LEVEL_TYPE_LIST;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */
@BaseTask("warnLogTask")
public class WarnLogTask implements TaskService {
    private Logger logger = Logger.getLogger(this.getClass());

    private static final ExecutorService SEARCH_POOL = Executors.newFixedThreadPool(10);

    private static final ExecutorService SEND_POOL = Executors.newFixedThreadPool(10);
    @Override
    public ScheduledFuture<?> start(DBService db) {
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

        return scheduler.scheduleWithFixedDelay(() -> {
            try {
                // 查询所有告警日志
                List<WarnLog> unSendWarnLog = new CopyOnWriteArrayList<>();

                // 查询所有未成功发送消息的告警记录
                CompletableFuture.allOf(
                        GetWarnParamSelectRequest.WARN_LEVEL_TYPE_LIST.stream()
                                .map(item -> CompletableFuture.runAsync(() -> {
                                    String catalog = WARN_LOG_CATALOG + item.getValue();
                                    unSendWarnLog.addAll(getUnSendWarnLogSingleCatalog(catalog, Instant.ofEpochMilli(0), db));
                                }, SEARCH_POOL))
                                .toArray(CompletableFuture[]::new)
                ).join();

                if(unSendWarnLog.isEmpty()) return;

                // 重新发送消息
                CompletableFuture.allOf(
                                unSendWarnLog.stream()
                                        .map(warnLog -> CompletableFuture.runAsync(() -> {
                                            String sendType = warnLog.getSendType();
                                            String catalog = WARN_LOG_CATALOG + warnLog.getLevel();

                                            Optional.ofNullable(WarnSendMessageFactory.getWarnSendMessage(sendType))
                                                    .ifPresent(service -> {
                                                        // 发送成功修改告警记录
                                                        boolean success = service.send(warnLog.getTime(), warnLog.getLevel(),warnLog.getContent(), warnLog.getSendPath());

                                                        if(!success) return;

                                                        warnLog.setIsSend(1);

                                                        db.saveWithTimeSerial(catalog, warnLog.getKey(), warnLog, Instant.ofEpochMilli(Long.parseLong(warnLog.getTime())));
                                                    });
                                        }, SEND_POOL))
                                        .toArray(CompletableFuture[]::new)
                        )
                        .exceptionally(error -> {
                            logger.error("重发消息失败", error);
                            return null;
                        })
                        .join();
            }catch (Exception e) {
                e.printStackTrace();
            }

        },0 ,10, TimeUnit.MINUTES);
    }

    private List<WarnLog> getUnSendWarnLogSingleCatalog(String catalog, Instant beginTime, DBService dbService) {
        Map<String, Tuple2<Instant, Object>[]> stringMap = dbService.getsWithTimeSerial(catalog, beginTime, Instant.MAX);

        return stringMap
                .values()
                .stream()
                .map(item -> JSONUtil.toBean(String.valueOf(item[0]._2()), WarnLog.class))
                .filter(item -> item.getIsSend() == 0)
                .collect(Collectors.toList());
    }



}
