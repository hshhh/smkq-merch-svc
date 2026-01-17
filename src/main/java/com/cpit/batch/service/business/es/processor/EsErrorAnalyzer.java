package com.cpit.batch.service.business.es.processor;

import com.cpit.batch.service.business.es.domain.enumeration.EsFailureStatus;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class EsErrorAnalyzer {

    /**
     * 分析 ES 批量处理失败的原因
     *
     * @param t 失败原因
     * @return 失败状态枚举值
     */
    public static EsFailureStatus analyze(Throwable t) {
        String msg = t.getMessage() == null ? "" : t.getMessage().toLowerCase();

        if (t instanceof java.net.ConnectException || msg.contains("refused") || msg.contains("reset")) {
            return EsFailureStatus.DOWN;
        }

        if (t instanceof java.net.SocketException || msg.contains("timeout")) {
            return EsFailureStatus.TIMEOUT;
        }

        if (msg.contains("circuit_breaking") || msg.contains("too_many_requests")) {
            return EsFailureStatus.REJECTED;
        }
        return EsFailureStatus.UNKNOWN;
    }
}
