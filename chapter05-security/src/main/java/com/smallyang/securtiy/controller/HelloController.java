package com.smallyang.securtiy.controller;

import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 03:56
 */
@RestController
public class HelloController {


    @PreAuthorize("hasRole('admin')")
    @GetMapping("/hello")
    public Mono<String> hello(){

        return Mono.just("hello world!");
    }


    // 角色 haha： ROLE_haha：角色
    // 沒有ROLE 前綴是權限
    //覆雜的SpEL表達式
    @PreAuthorize("hasRole('delete')")
//    @PreAuthorize("hasAuthority('haha')")
    @GetMapping("/world")
    public Mono<String> world(){
        return Mono.just("world!!!");
    }
}