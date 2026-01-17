package com.cpit.batch.service.business.es.domain.enumeration;

/**
 *  ES 同步失败状态
 * @author huangshihao
 */
public enum EsFailureStatus {

    TIMEOUT,

    DOWN,

    REJECTED,

    DATA_ERROR,

    UNKNOWN
}
