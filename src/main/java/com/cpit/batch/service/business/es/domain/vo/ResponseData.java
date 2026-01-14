package com.cpit.batch.service.business.es.domain.vo;

public class ResponseData<T> {
    private int code;
    private String message;
    private T data;

    public ResponseData() {
    }

    public ResponseData(int code, String message, T data) {
        this.code = code;
        this.message = message;
        this.data = data;
    }

    public static <T> ResponseData<T> success(T data) {
        return new ResponseData<>(200, "success", data);
    }

    public static <T> ResponseData<T> error(int code, String message) {
        return new ResponseData<>(code, message, null);
    }

    public int getCode() {
        return code;
    }

    public void setCode(int code) {
        this.code = code;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    public T getData() {
        return data;
    }

    public void setData(T data) {
        this.data = data;
    }
}