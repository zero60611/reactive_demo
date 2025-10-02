package com.smallyang.webflux;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 02:42
 */
//@EnableWebFlux // 注解： 開啟WebFlux自定義； 禁用WebFLux的默認效果，完全自定義
// WebFluxAutoConfiguration 的自動配置會生效

//@EnableWebFlux //開啟@EnableWebFlux的話會導致 所有WebFluxAutoConfiguration 配置默認效果全部失效
@SpringBootApplication
public class WebFluxMainApplication {

    public static void main(String[] args) {
        SpringApplication.run(WebFluxMainApplication.class,args);
    }
}