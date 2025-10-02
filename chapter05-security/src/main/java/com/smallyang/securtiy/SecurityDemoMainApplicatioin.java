package com.smallyang.securtiy;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 03:55
 */

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Spring Security 默認行為： 所有請求都需要登錄才能訪問
 * 1、SecurityAutoConfiguration：  以前的作法
 *          導入 SecurityFilterChain 組件： 默認所有請求都需要登錄才可以訪問、默認登錄頁
 *
 * 2、SecurityFilterAutoConfiguration：
 * 3、ReactiveSecurityAutoConfiguration：
 *          導入 ServerHttpSecurityConfiguration 配置：注解導入 ServerHttpSecurityConfiguration
 * 4、MethodSecurityAspectJAutoProxyRegistrar：
 */

@SpringBootApplication
public class SecurityDemoMainApplicatioin {

    public static void main(String[] args) {
        SpringApplication.run(SecurityDemoMainApplicatioin.class,args);
    }
}
