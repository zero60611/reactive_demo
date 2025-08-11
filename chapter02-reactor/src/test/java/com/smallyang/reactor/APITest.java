package com.smallyang.reactor;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.context.Context;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 下午 02:03
 */
public class APITest {


    @Test
    void next() {

        Integer block = Flux.just(1, 2, 3)
                .next()
                .block();
        System.out.println(block);
    }

    //Context-API： https://projectreactor.io/docs/core/release/reference/#context
    @Test
    //ThreadLocal在響應式編程中無法使用。
    //響應式中，數據流期間共享數據，Context API: Context：讀寫 ContextView：只讀；
    void threadlocal() {

        //支持Context的中間操作
        Flux.just(1, 2, 3)
                .transformDeferredContextual((flux, context) -> {
                    System.out.println("flux = " + flux);
                    System.out.println("context = " + context);
                    return flux.map(i -> i + "==>" + context.get("prefix"));
                })
                //上遊能拿到下遊的最近一次數據
                .contextWrite(Context.of("prefix", "哈哈"))
                //ThreadLocal共享了數據，上遊的所有人能看到; Context由下遊傳播給上遊
                .subscribe(v -> System.out.println("v = " + v));


        //以前 命令式編程

//        controller -- service -- dao
        //響應式編程 dao(10：數據源) --> service(10) --> controller(10); 從下遊反向傳播


    }


    @Test
    void paralleFlux() throws IOException {
        // 百萬數據，8個線程，每個線程處理100，進行分批處理一直處理結束

        Flux.range(1, 1000000)
                .buffer(100)
                .parallel(8)
                .runOn(Schedulers.newParallel("yy"))
                .log()
                .flatMap(list -> Flux.fromIterable(list))
                .collectSortedList(Integer::compareTo)
                .subscribe(v -> System.out.println("v = " + v));


        System.in.read();
    }


    @Test
    void block() {
//
//        Integer integer = Flux.just(1, 2, 4)
//                .map(i -> i + 10)
//                .blockLast();
//        System.out.println(integer);


        List<Integer> integers = Flux.just(1, 2, 4)
                .map(i -> i + 10)
                .collectList()
                .block(); // 也是一種訂閱者； BlockingMonoSubscriber

        System.out.println("integers = " + integers);
    }


    @Test
    void sinks() throws InterruptedException, IOException {

//       Flux.create(fluxSink -> {
//           fluxSink.next("111")
//       })

//        Sinks.many(); //發送Flux數據。
//        Sinks.one(); //發送Mono數據


        // Sinks： 接受器，數據管道，所有數據順著這個管道往下走的

        //Sinks.many().unicast(); //單播：  這個管道只能綁定單個訂閱者（消費者）
        //Sinks.many().multicast();//多播： 這個管道能綁定多個訂閱者
        //Sinks.many().replay();//重放： 這個管道能重放元素。 是否給後來的訂閱者把之前的元素依然發給它；

        // 從頭消費還是從訂閱的那一刻消費；

//        Sinks.Many<Object> many = Sinks.many()
//                .multicast() //多播
//                .onBackpressureBuffer(); //背壓隊列

        //默認訂閱者，從訂閱的那一刻開始接元素

        //發布者數據重放； 底層利用隊列進行緩存之前數據
//        Sinks.Many<Object> many = Sinks.many().replay().limit(3);
//
//        new Thread(()->{
//            for (int i = 0; i < 10; i++) {
//                many.tryEmitNext("a-"+i);
//                try {
//                    Thread.sleep(1000);
//                } catch (InterruptedException e) {
//                    throw new RuntimeException(e);
//                }
//            }
//        }).start();
//
//
//
//        //訂閱
//        many.asFlux().subscribe(v-> System.out.println("v1 = " + v));
//
//        new Thread(()->{
//            try {
//                Thread.sleep(5000);
//            } catch (InterruptedException e) {
//                throw new RuntimeException(e);
//            }
//            many.asFlux().subscribe(v-> System.out.println("v2 = " + v));
//        }).start();


        Flux<Integer> cache = Flux.range(1, 10)
                .delayElements(Duration.ofSeconds(1)) //不調緩存默認就是緩存所有
                .cache(1);   //緩存兩個元素； 默認全部緩存


        cache.subscribe();//緩存元素;


        // 最定義訂閱者
        new Thread(() -> {
            try {
                Thread.sleep(5000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            cache.subscribe(v -> System.out.println("v = " + v));
        }).start();


        System.in.read();


    }


    @Test
    void retryAndTimeout() throws IOException {

        Flux.just(1)
                .delayElements(Duration.ofSeconds(3))
                .log()
                .timeout(Duration.ofSeconds(2))
                .retry(2) // 把流從頭到尾重新請求一次
                .onErrorReturn(2)
                .map(i -> i + "haha")
                .subscribe(v -> System.out.println("v = " + v));


        System.in.read();

    }


    void createOrder() {
        //1、校驗訂單；價格有問題；
        // 只需要敲正確的業務代碼，所有的業務異常，全部拋出我們自定義異常，由全局異常處理器進行統一處理
//        throw new GmallException(ResultCodeEnum.ORDER_PRICE_INVAILID);
    }


    // 默認：錯誤是一種中斷行為；
    // subscribe: 消費者可以感知 正常元素try 與 流發生的錯誤catch ;
    // 更多的錯誤處理：
    // java  錯誤處理
    @Test
    void error() throws IOException {
//        Flux.just(1, 2, 0, 4)
//                .map(i -> "100 / " + i + " = " + (100 / i))
//                .onErrorReturn(NullPointerException.class,"哈哈-6666")
//                .subscribe(v-> System.out.println("v = " + v),
//                        err -> System.out.println("err = " + err),
//                        ()-> System.out.println("流結束")); // error handling example

//
//        Flux.just(1, 2, 0, 4)
//                .map(i -> "100 / " + i + " = " + (100 / i))
//                .onErrorResume(err -> hahaha(err))
//                .subscribe(v -> System.out.println("v = " + v),
//                        err -> System.out.println("err = " + err),
//                        () -> System.out.println("流結束"));


//                Flux.just(1, 2, 0, 4)
//                .map(i -> "100 / " + i + " = " + (100 / i))
//                .onErrorResume(err -> Flux.error(new BusinessException(err.getMessage()+"：炸了")))


//        Flux.just(1, 2, 0, 4)
//                .map(i -> "100 / " + i + " = " + (100 / i))
//                .onErrorMap(err-> new BusinessException(err.getMessage()+": 又炸了..."))
//                .subscribe(v -> System.out.println("v = " + v),
//                        err -> System.out.println("err = " + err),
//                        () -> System.out.println("流結束"));

//        Flux.just(1, 2, 3, 4)
//                .map(i -> "100 / " + i + " = " + (100 / i))
//                .doOnError(err -> {
//                    System.out.println("err已被記錄 = " + err);
//                })
//                .doFinally(signalType -> {
//                    System.out.println("流信號："+signalType);
//                })
//                .subscribe(v -> System.out.println("v = " + v),
//                        err -> System.out.println("err = " + err),
//                        () -> System.out.println("流結束"));


//        Flux.just(1,2,3,0,5)
//                .map(i->10/i)
//                .onErrorContinue((err,val)->{
//                    System.out.println("err = " + err);
//                    System.out.println("val = " + val);
//                    System.out.println("發現"+val+"有問題了，繼續執行其他的，我會記錄這個問題");
//                }) //發生
//                .subscribe(v-> System.out.println("v = " + v),
//                        err-> System.out.println("err = " + err));

        Flux<Long> map = Flux.interval(Duration.ofSeconds(1))
                .map(i -> 10 / (i - 10));


        map.//onErrorStop： 錯誤後停止流. 源頭中斷，所有監聽者全部結束; 錯誤結束
//                 onErrorComplete() //把錯誤結束信號，替換為正常結束信號； 正常結束
        subscribe(v -> System.out.println("v = " + v),
        err -> System.out.println("err = " + err),
        () -> System.out.println("流正常結束"));

        map.subscribe(v -> System.out.println("v1 = " + v),
                err -> System.out.println("err1 = " + err),
                () -> System.out.println("流正常結束1"));


        System.in.read();

    }

    class BusinessException extends RuntimeException {
        public BusinessException(String msg) {
            super(msg);
        }
    }

    Mono<String> hahaha(Throwable throwable) {
        if (throwable.getClass() == NullPointerException.class) {

        }

        return Mono.just("哈哈-" + throwable.getMessage());
    }

    /**
     * zip: 無法結對的元素會被忽略；
     * 最多支持8流壓縮；
     */
    @Test
    void zip() {
        //Tuple：元組；
        // Flux< Tuple2:<Integer,String> >


//        Flux.zip(Flux.just(1,2),Flux.just(1,2),Flux.just(2,3),Flux.just(1))
//                .map(tuple->{
//                    tuple.get
//                })


//        Flux.just(1,2,3)
//                .zipWith(Flux.just("a","b","c","d"))
//                .map(tuple -> {
//                    Integer t1 = tuple.getT1(); //元組中的第一個元素
//                    String t2 = tuple.getT2();// 元組中的第二個元素
//                    return t1 + "==>" + t2;
//                })
//                .log()
//                .subscribe(v-> System.out.println("v = " + v));


    }

    /**
     * concat： 連接； A流 所有元素和 B流所有元素拼接
     * merge：合並； A流 所有元素和 B流所有元素 按照時間序列合並
     * mergeWith：
     * mergeSequential： 按照哪個流先發元素排隊
     */
    @Test
    void merge() throws IOException {

        Flux.mergeSequential();

        Flux.merge(
                        Flux.just(1, 2, 3).delayElements(Duration.ofSeconds(1)),
                        Flux.just("a", "b").delayElements(Duration.ofMillis(1500)),
                        Flux.just("haha", "hehe", "heihei", "xixi").delayElements(Duration.ofMillis(500)))
                .log()
                .subscribe();

        Flux.just(1, 2, 3).mergeWith(Flux.just(4, 5, 6));

        System.in.read();
    }

    /**
     * defaultIfEmpty:  靜態兜底數據
     * switchIfEmpty:  空轉換； 調用動態兜底方法；  返回新流數據
     */
    @Test
    void empty() {
        //Mono.just(null);//流里面有一個null值元素
        //Mono.empty();//流里面沒有元素，只有完成信號/結束信號


        haha()
                .switchIfEmpty(hehe())//如果發布者元素為null，指定默認值，否則用發布者的值；
                .subscribe(v -> System.out.println("v = " + v));

    }

    Mono<String> hehe() {
        return Mono.just("兜底數據...");
    }

    Mono<String> haha() {
        return Mono.empty();
    }

    /**
     * transform:
     * transformDeferred:
     * *      * 、、、
     */
    @Test
    //把流變形成新數據
    void transform() {

        AtomicInteger atomic = new AtomicInteger(0);

        Flux<String> flux = Flux.just("a", "b", "c")
                .transform(values -> {
                    // ++atomic
                    if (atomic.incrementAndGet() == 1) {
                        //如果是：第一次調用，老流中的所有元素轉成大寫
                        return values.map(String::toUpperCase);
                    } else {
                        //如果不是第一次調用，原封不動返回
                        return values;
                    }
                });

        //transform 無defer，不會共享外部變量的值。 無狀態轉換; 原理，無論多少個訂閱者，transform只執行一次
        //transform 有defer，會共享外部變量的值。   有狀態轉換; 原理，無論多少個訂閱者，每個訂閱者transform都只執行一次
        flux.subscribe(v -> System.out.println("訂閱者1：v = " + v));
        flux.subscribe(v -> System.out.println("訂閱者2：v = " + v));
    }


    /***
     * concatMap： 一個元素可以 變很多單個； 對於元素類型無限制
     * concat： Flux.concat; 靜態調用
     * concatWith： 連接的流和老流中的元素類型要一樣
     *
     */
    @Test
    void concatMap() {

        Flux.just(1, 2)
                .concatWith(Flux.just(4, 5, 6))
                .log()
                .subscribe();

        //連接
//        Flux.concat(Flux.just(1,2),Flux.just("h","j"),Flux.just("haha","hehe"))
//                .log()
//                .subscribe();

        //Mono、FLux：發布者
//        Flux.just(1,2)
//                .concatMap(s->  Flux.just(s+"->a",1))
//                .log()
//                .subscribe();

    }

    /**
     * flatMap、
     */
    @Test
    //扁平化
    void flatrMap() {
        Flux.just("zhang san", "li si")
                .flatMap(v -> {
                    String[] s = v.split(" ");
                    return Flux.fromArray(s); //把數據包裝成多元素流
                })
                .log()
                .subscribe();//兩個人的名字，按照空格拆分，打印出所有的姓與名
    }

    /**
     * filter、
     * onSubscribe：流被訂閱
     * request(unbounded)：請求無限數據
     * onNext(2): 每個數據到達
     * onNext(4): 每個數據達到
     * onComplete：流結束
     */
    @Test
    void filter() {

        Flux.just(1, 2, 3, 4)  //流發布者
                .log() // 1,2,3,4
                .filter(s -> s % 2 == 0) //過濾偶數, 消費上面的流，request(1); request(1);
//                .log() // 2,4
                .subscribe(); //最終消費者;
    }
}
