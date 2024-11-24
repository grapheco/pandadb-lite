package org.grapheco.pandadb.server.web.service.impl;

import org.grapheco.pandadb.server.web.core.mail.MailSentUtil;
import org.grapheco.pandadb.server.web.enums.WarnLevelTypeEnum;
import org.grapheco.pandadb.server.web.service.WarnSendMessage;
import org.grapheco.pandadb.server.web.core.mail.MailSentUtil;
import org.grapheco.pandadb.server.web.enums.WarnLevelTypeEnum;
import org.grapheco.pandadb.server.web.service.WarnSendMessage;
import org.grapheco.pandadb.server.web.core.mail.MailSentUtil;
import org.grapheco.pandadb.server.web.enums.WarnLevelTypeEnum;
import org.grapheco.pandadb.server.web.service.WarnSendMessage;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;

/**
 * @author tmf
 * @description:
 * @date 2024-10-12
 */
public class SendEmailMessage implements WarnSendMessage {
    @Override
    public boolean send(String time, String level, String message, String path) {
        // 格式化时间
        Instant instant = Instant.ofEpochMilli(Long.parseLong(time));
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneId.of("UTC"));
        String formattedDateTime = formatter.format(instant);

        // 获取级别
        String levelDesc = Arrays.stream(WarnLevelTypeEnum.values())
                .filter(item -> item.getValue().equals(level))
                .findFirst()
                .map(WarnLevelTypeEnum::getDescription)
                .orElse("info");

        // 封装邮件HTML
        String content = String.format(
                WARN_HTML_FORMAT,
                formattedDateTime,
                level,
                levelDesc,
                message
        );

        // 发送邮件
        return MailSentUtil.send(path, "告警信息", content, true);
        //return true;
    }


    private static final String WARN_HTML_FORMAT = "<!DOCTYPE html>\n" +
            "<html lang=\"zh-CN\">\n" +
            "<head>\n" +
            "    <meta charset=\"UTF-8\">\n" +
            "    <meta name=\"viewport\" content=\"width=device-width, initial-scale=1.0\">\n" +
            "    <title>告警信息展示</title>\n" +
            "    <style>\n" +
            "        body {\n" +
            "            font-family: Arial, sans-serif;\n" +
            "            background-color: #f4f4f4;\n" +
            "            margin: 0;\n" +
            "            padding: 20px;\n" +
            "        }\n" +
            "        .alert-container {\n" +
            "            background-color: #fff;\n" +
            "            padding: 20px;\n" +
            "            margin-bottom: 20px;\n" +
            "            border-radius: 5px;\n" +
            "            box-shadow: 0 0 10px rgba(0, 0, 0, 0.1);\n" +
            "            max-width: 600px;\n" +
            "            margin: 0 auto;\n" +
            "        }\n" +
            "        .alert-header {\n" +
            "            display: flex;\n" +
            "            justify-content: space-between;\n" +
            "            align-items: center;\n" +
            "            margin-bottom: 10px;\n" +
            "        }\n" +
            "        .alert-time {\n" +
            "            font-size: 14px;\n" +
            "            color: #888;\n" +
            "        }\n" +
            "        .alert-level {\n" +
            "            padding: 5px 10px;\n" +
            "            border-radius: 3px;\n" +
            "            color: #fff;\n" +
            "            font-weight: bold;\n" +
            "        }\n" +
            "        .alert-level.badly {\n" +
            "            background-color: #e74c3c;\n" +
            "        }\n" +
            "        .alert-level.normal {\n" +
            "            background-color: #f1c40f;\n" +
            "        }\n" +
            "        .alert-level.info {\n" +
            "            background-color: #2ecc71;\n" +
            "        }\n" +
            "        .alert-content {\n" +
            "            font-size: 16px;\n" +
            "        }\n" +
            "    </style>\n" +
            "</head>\n" +
            "<body>\n" +
            "<div class=\"alert-container\">\n" +
            "    <div class=\"alert-header\">\n" +
            "        <div class=\"alert-time\">时间: %s</div>\n" +
            "        <div class=\"alert-level %s\">级别: %s</div>\n" +
            "    </div>\n" +
            "    <div class=\"alert-content\">\n" +
            "       %s\n" +
            "    </div>\n" +
            "</div>\n" +
            "\n" +
            "</body>\n" +
            "</html>";
}
