package com.cpit.batch.service.business.es.domain.enumeration;

/**
 * 重试状态枚举
 */
public enum SyncRetryStatusEnum {

    PENDING(0, "待重试"),
    SUCCESS(1, "成功"),
    DEAD(2, "死信")
    ;

    private final int code;

    private final String desc;

    SyncRetryStatusEnum(int code, String desc) {
        this.code = code;
        this.desc = desc;
    }

    public int getCode() {
        return code;
    }

    public String getDesc() {
        return desc;
    }
}
