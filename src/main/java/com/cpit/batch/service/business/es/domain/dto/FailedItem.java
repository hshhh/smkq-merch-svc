package com.cpit.batch.service.business.es.domain.dto;

import lombok.AllArgsConstructor;
import lombok.Data;

/**
 * 失败项信息 merchNo和对应的错误信息
 * @author huangshihao
 */
@Data
@AllArgsConstructor
public class FailedItem {
    private final String merchNo;
    private final String errorMessage;

    public static FailedItem of(String merchNo, String errorMessage) {
       return new FailedItem(merchNo, errorMessage);
    }
}
