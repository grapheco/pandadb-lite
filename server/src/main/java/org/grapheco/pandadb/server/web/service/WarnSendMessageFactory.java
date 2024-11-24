package org.grapheco.pandadb.server.web.service;

import org.grapheco.pandadb.server.web.enums.WarnSendTypeEnum;
import org.grapheco.pandadb.server.web.service.impl.SendEmailMessage;
import org.grapheco.pandadb.server.web.enums.WarnSendTypeEnum;

import static org.grapheco.pandadb.server.web.enums.WarnSendTypeEnum.EMAIL;

/**
 * @author tmf
 * @description:
 * @date 2024-10-12
 */
public class WarnSendMessageFactory {
    private static WarnSendMessage EMAIL_SERVICE = null;

    public static WarnSendMessage getWarnSendMessage(String type){
         if(WarnSendTypeEnum.EMAIL.getValue().equals(type)){
            if(EMAIL_SERVICE == null){
                EMAIL_SERVICE = new SendEmailMessage();
            }
            return EMAIL_SERVICE;
        }

        return null;
    }
}
