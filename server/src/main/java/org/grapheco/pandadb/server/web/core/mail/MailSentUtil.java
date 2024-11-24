package org.grapheco.pandadb.server.web.core.mail;

import cn.hutool.extra.mail.Mail;
import cn.hutool.extra.mail.MailAccount;
import com.sun.mail.util.MailSSLSocketFactory;

import static org.grapheco.pandadb.server.web.core.mail.MailConstant.*;

/**
 * @author tmf
 * @description:
 * @date 2024-10-18
 */
public class MailSentUtil {
    private static final MailAccount MAIL_ACCOUNT = new MailAccount();

    static {
        try {
            MAIL_ACCOUNT.setAuth(true);
            MAIL_ACCOUNT.setSslEnable(true);

            MAIL_ACCOUNT.setHost(HOST);
            MAIL_ACCOUNT.setPort(PORT);
            MAIL_ACCOUNT.setFrom(FROM);
            MAIL_ACCOUNT.setUser(USER);
            MAIL_ACCOUNT.setPass(PASS);

            MailSSLSocketFactory sf = new MailSSLSocketFactory();
            sf.setTrustAllHosts(true);
            MAIL_ACCOUNT.setCustomProperty("mail.smtp.ssl.socketFactory", sf);
        }catch (Exception e) {
            e.printStackTrace();
        }

    }
    public static boolean send(String toPath, String title, String content, boolean isHtml) {
        try {
            Mail.create(MAIL_ACCOUNT)
                    .setTos(toPath)
                    .setTitle(title)
                    .setContent(content)
                    .setHtml(isHtml)
                    .send();
        }catch (Exception e) {
            e.printStackTrace();
            return false;
        }

        return true;
    }

}
