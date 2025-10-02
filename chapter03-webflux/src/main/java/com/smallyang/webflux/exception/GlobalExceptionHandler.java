package com.smallyang.webflux.exception;

import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 02:38
 */
//全局異常處理
@RestControllerAdvice
public class GlobalExceptionHandler {



    @ExceptionHandler(ArithmeticException.class)
    public String error(ArithmeticException exception){
        System.out.println("發生了數學運算異常"+exception);

        //返回這些進行錯誤處理；
//        ProblemDetail：建造者：聲明式編程、鏈式調⽤
//        ErrorResponse ：

        return "炸了，哈哈...";
    }
}