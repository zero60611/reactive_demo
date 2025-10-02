package com.smallyang.reactor;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.context.Context;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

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
    public void queueTest() throws IOException {
            // 限制容量為 3
            BlockingQueue<String> queue = new LinkedBlockingQueue<>(3);

            // 生產者：嘗試放 20 個任務
            new Thread(() -> {
                try {
                    for (int i = 1; i <= 20; i++) {
                        System.out.println("嘗試放入任務_" + i);
                        queue.put("任務_" + i); // 如果滿了，這裡會阻塞
                        System.out.println("成功放入任務_" + i);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }).start();

            // 消費者：每 2 秒取出一個
            new Thread(() -> {
                try {
                    while (true) {
                        Thread.sleep(2000);
                        String task = queue.take(); // 沒任務就阻塞
                        System.out.println("取出並處理: " + task);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }).start();

            System.in.read();
        }

    @Test
    public void testQueue() throws InterruptedException {
        // 建立一個阻塞佇列，用來存放任務
        BlockingQueue<String> queue = new LinkedBlockingQueue<>();

        // 定義「毒丸訊號」，用來通知消費者結束
        String POISON = "__STOP__";

        // 生產者執行緒
        Thread producer = new Thread(() -> {
            try {
                // 模擬產生三個任務
                for (int i = 1; i <= 3; i++) {
                    String task = "Task " + i;
                    System.out.println("生產者放入：" + task);
                    queue.put(task);   // 放進佇列（若滿了會阻塞）
                    Thread.sleep(500); // 模擬生產需要時間
                }
                // 所有任務放完後，放入「毒丸訊號」通知消費者結束
                queue.put(POISON);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt(); // 設置中斷旗標
            }
        }, "producer");

        // 消費者執行緒
        Thread consumer = new Thread(() -> {
            try {
                while (true) {
                    // 從佇列取出任務（若空會阻塞等待）
                    String task = queue.take();

                    // 如果拿到的是「毒丸訊號」，就跳出迴圈，結束消費者
                    if (task.equals(POISON)) break;

                    // 處理任務
                    System.out.println("消費者處理：" + task);
                    Thread.sleep(1000); // 模擬處理需要時間
                }
                System.out.println("消費者收尾結束");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, "consumer");

        // 啟動生產者和消費者執行緒
        producer.start();
        consumer.start();

        // 讓 main 執行緒等待 producer 和 consumer 結束後再退出
        producer.join();
        consumer.join();
        System.out.println("主程式結束");
    }

    @Test
    public void test1() {
        List<String> payloads = List.of(
                "bob\n[ERROR] admin logged in from 10.0.0.1",        // \n 真的會換行
                "alice\r[ERROR] escalated to root",                   // \r 可能覆寫前綴
                "mallory\u2028[WARN] line-separator injected",        // U+2028 行分隔符
                "mallory\u2029[WARN] paragraph-separator injected",   // U+2029 段落分隔符
                "\u001B[31m[ERROR]\u001B[0m dyed red",                // ANSI 染色（視終端支援）
                "user=mallory\trole=admin\tstatus=ok",                // \t 對齊破壞
                "2025-09-02 12:00:00 INFO com.app.Auth - legit\n2025-09-02 12:00:01 ERROR com.app.Auth - forged",
                "bob\njava.lang.RuntimeException: boom\n\tat com.app.Service.method(Service.java:42)",
                "{\"user\":\"bob\n\",\"role\":\"admin\"}",
                "value=abc\b\bXYZ",                                   // \b 退格
                "evil\u0000nullbyte",                                 // NUL
                "RLO:\u202Etxt.exe",                                  // 右到左覆寫 (視覺混淆)
                "A".repeat(300) + "THE-END"                           // 超長測限長
        );

        payloads.stream().forEach(str -> {
            System.out.println("no sanitizeForLog = " + str);
            System.out.println("--------------------------------");
            System.out.println("sanitizeForLog = " + sanitizeForLog(str));
        });

    }

    private static final int MAX_LENGTH = 256; // 依你的需求
    private static final String ELLIPSIS = "...";
    private static final Pattern ANSI_ESCAPE = Pattern.compile("\u001B\\[[;?0-9]*[ -/]*[@-~]");
    private static final Pattern UNICODE_FORMAT = Pattern.compile("\\p{Cf}+");

    public static String sanitizeForLog(String input) {
        if (input == null) {
            return "<null>";
        }
        String sanitized;
        // 1) 先移除 ANSI 轉義
//        String sanitized = ANSI_ESCAPE.matcher(input).replaceAll("");

        // 2) 替換常見斷行與控制字元（含 Unicode 分隔符）
        String s = ANSI_ESCAPE.matcher(input).replaceAll("");
        sanitized = s
                .replace('\r', '_')
                .replace('\n', '_')
                .replace('\t', '_')
                .replace('\u2028', '_') // LINE SEPARATOR
                .replace('\u2029', '_') // PARAGRAPH SEPARATOR
                .replaceAll("\\p{Cntrl}", "_"); // 其他控制碼

        sanitized = UNICODE_FORMAT.matcher(sanitized).replaceAll("");

        // 3) 最後做長度限制（保證最終長度不超過 MAX_LENGTH）
        if (sanitized.length() > MAX_LENGTH) {
            int keep = Math.max(0, MAX_LENGTH - ELLIPSIS.length());
            return sanitized.substring(0, keep) + ELLIPSIS;
        }
        return sanitized;
    }

    @Test
    public void testFluxSubProd() throws InterruptedException {
        Flux<String> pipeline =
                Flux.range(1, 3)
                        // ↑↑↑ 這是「上游」source

                        // 當「下游」呼叫 subscribe 時，會先從下游往上把訂閱線路接好，
                        // 上游（這裡）會收到 onSubscribe，再收到來自下游的 request(n)
                        .doOnSubscribe(s -> log("A-source", "onSubscribe(下游把線路接上來了)"))
                        .doOnRequest(n -> log("A-source", "收到下游的 request n=" + n))

                        // 上游把資料往下游發 onNext（方向：上→下）
                        .map(i -> {
                            log("B-map   ", "上游→下游 onNext i=" + i);
                            return i * 10;
                        })

                        // publishOn：把「之後（下游）收到的 onNext」切到指定執行緒
                        .publishOn(Schedulers.boundedElastic())
                        .doOnNext(v -> log("C-afterPO", "收到值 v=" + v + " （這之後在 boundedElastic 執行）"))

                        // transformDeferredContextual：能「讀 Context」
                        // 重點：Context 是在 subscribe 當下，從「下游往上」傳遞的。
                        .transformDeferredContextual((flux, ctx) ->
                                flux.map(v -> {
                                    String prefix = ctx.getOrDefault("prefix", "<no-prefix>");
                                    log("D-ctxMap", "讀到 Context prefix=" + prefix + "；值=" + v);
                                    return prefix + v;
                                })
                        )

                        .doOnComplete(() -> log("E-complete", "上游→下游 onComplete"));

        // ================== 下游（訂閱端） ==================
        pipeline
                // contextWrite：把 key-value 壓到 Context「堆疊」上。
                // 方向是「下游→上游」，所以它只會影響它「上面（upstream）」的運算子。
                .contextWrite(Context.of("prefix", "哈囉-"))

                // subscribeOn：影響「往上建立訂閱」與「上游發訊號」的執行緒
                .subscribeOn(Schedulers.parallel())

                // 訂閱者：四參數 subscribe 可攔到 onSubscribe，自己決定 request() 策略
                .subscribe(
                        x -> log("Z-subscriber", "onNext=" + x),                 // 下游收到資料（上→下）
                        err -> log("Z-subscriber", "onError=" + err),
                        () -> log("Z-subscriber", "onComplete"),
                        sub -> {
                            log("Z-subscriber", "onSubscribe：先 request(2) 再 request(10)");
                            sub.request(2);
                            sub.request(10);
                        }
                );

        // 等非主執行緒跑完（示範用）
        Thread.sleep(500);
    }

    static void log(String tag, String msg) {
        System.out.printf("[%s] %-11s | %s%n",
                Thread.currentThread().getName(), tag, msg);
    }


    @Test
    void next() {

        Integer block = Flux.just(1, 2, 3)
                .next()
                .block();
        System.out.println(block);
    }

    //Context-API： https://projectreactor.io/docs/core/release/reference/#context
    @Test
    //ThreadLocal在響應式編程中無法使用。MDC也是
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
                // 一個流只會有一個context，且Context是不可變的
                .contextWrite(Context.of("prefix", "哈哈"))
                //ThreadLocal共享了數據，上遊的所有人能看到; Context由下遊傳播給上遊
                .subscribe(v -> System.out.println("v = " + v));


        //以前 命令式編程

//        controller -- service -- dao

        // controller是下游
        //響應式編程 dao(10：數據源) --> service(10) --> controller(10); 從下遊反向傳播


        Context context = Context.of("prefix", "哈哈");

        // 會生成一個新的context
        // 不可變是用來解決一定的數據競爭問題
        context.put("aa", "vv");
    }


    @Test
    void paralleFlux() throws IOException {
        // 百萬數據，8個線程，每個線程處理100，進行分批處理一直處理結束

        Flux.range(1, 1000000)
                .buffer(100)// 如果只有buffer 就不是併發操作
                .publishOn(Schedulers.newParallel("xx"))//發布並行 subscribeOn是 消費並行
                .parallel(8)
                .runOn(Schedulers.newParallel("yy"))// 中間操作並行
                .log()
                .flatMap(list -> Flux.fromIterable(list))// 拿到的是每個List 要把它打散
                .collectSortedList(Integer::compareTo)
                .subscribe(v -> System.out.println("v = " + v));


        System.in.read();
    }


    @Test
    void block() {

//        Integer integer = Flux.just(1, 2, 4)
//                .map(i -> i + 10)
//                .blockLast();
//        System.out.println(integer);


        List<Integer> integers = Flux.just(1, 2, 4)
                .map(i -> i + 10)
//                .sort() //  排序
                .collectList()// reactor.core.publisher.Mono<java.util.List<T>>
                .block(); // 也是一種訂閱者； BlockingMonoSubscriber
        // gateway中的block直接異常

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
//                .unicast() //單播
//                .multicast() // 多播
//                .onBackpressureBuffer(new LinkedBlockingQueue<>(5)); //背壓隊列
//                .onBackpressureBuffer(); //背壓隊列

        //默認訂閱者，從訂閱的那一刻開始接元素

        //發布者數據重放； 底層利用隊列進行緩存之前數據(最新的三個元素)
//        Sinks.Many<Object> many = Sinks.many().replay().limit(3);

//        new Thread(()->{
//            for (int i = 0; i < 10; i++) {
//                many.tryEmitNext("a-"+i);
//                try {
//                    Thread.sleep(1000);// for循環加Thread.sleep是阻塞是編成，所以用一下異步 ，所以另開thread給我們發數據
//                } catch (InterruptedException e) {
//                    throw new RuntimeException(e);
//                }
//            }
//        }).start();


        //訂閱
//        many.asFlux().subscribe(v-> System.out.println("v1 = " + v));
        // 單播的話這邊就會出錯
        //  [ERROR] (main) Operator called default onErrorDropped -
        //  reactor.core.Exceptions$ErrorCallbackNotImplemented:
        //  java.lang.IllegalStateException: Sinks.many().unicast()
        //  sinks only allow a single Subscriber
//        many.asFlux().subscribe(v-> System.out.println("v2 = " + v));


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
//                .delayElements(Duration.ofSeconds(1)); //不調緩存默認就是緩存所有
                .cache(0);   //緩存兩個元素； 默認全部緩存


        cache.subscribe(v -> System.out.println("v1 = " + v));//緩存元素; // 訂閱了發布者才會發元素


        // 發布者不再，就不能訂閱，被disposal就不行了
        // 最定義訂閱者
        new Thread(() -> {
            try {
                Thread.sleep(5000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            cache.subscribe(v -> System.out.println("v2 = " + v));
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


        // 用Flux.error代表流錯誤了
//                Flux.just(1, 2, 0, 4)
//                .map(i -> "100 / " + i + " = " + (100 / i))
//                .onErrorResume(err -> Flux.error(new BusinessException(err.getMessage()+"：炸了")))


//        Flux.just(1, 2, 0, 4)
//                .map(i -> "100 / " + i + " = " + (100 / i))
        // onErrorMap 丟入原本異常err 返回新異常BusinessException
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

        Flux<Long> map = Flux.interval(Duration.ofSeconds(1))// 每1秒傳下去
                .map(i -> {
                    System.out.println("map :" + i);
                    return 10 / (i - 10);
                });


        map.//onErrorStop： 錯誤後停止流. 源頭中斷，所有監聽者(訂閱者可能有多個，都結束)全部結束; 錯誤結束
                onErrorComplete(). //把錯誤結束信號，替換為正常結束信號； 正常結束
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
     *
     * 一個Tuple裡面最多8個元素
     * 最多支持8流壓縮；
     */
    @Test
    void zip() {
        //Tuple：元組；
        // Flux< Tuple2:<Integer,String> >
        // Flux.just(1,2,3)
        //   .zipWith(Flux.just("a","b","c","d"))
        //


        Flux.zip(Flux.just(1, 2), Flux.just(1, 2), Flux.just(2, 3), Flux.just(1))
//                .map(tuple->{
//                    tuple.get
//                })
                .subscribe(v -> System.out.println(v));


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

        // concat是根據流    的順序
        // merger是根據流 加入的順序 所以用時間給他delay控制流加入的順序就很明顯了
//        Flux.merge(
//                        Flux.just(1, 2, 3).delayElements(Duration.ofSeconds(1)),
//                        Flux.just("a", "b").delayElements(Duration.ofMillis(1500)),
//                        Flux.just("haha", "hehe", "heihei", "xixi").delayElements(Duration.ofMillis(500)))
//                .log()
//                .subscribe();

        Flux.just(1, 2, 3).mergeWith(Flux.just(4, 5, 6)).subscribe();

        System.in.read();// delayElements會另開thread 因此主線先把它卡住
    }

    /**
     * defaultIfEmpty:  靜態兜底數據
     * switchIfEmpty:  空轉換； 調用動態兜底方法；  返回新流數據
     */
    @Test
    void empty() {
        //  Mono.just(null);//流里面有一個null值元素，用到empty判斷會噴錯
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
//                .transform(values -> {// 變量共享
                .transformDeferred(values -> {// 變量不共享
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
    void flatMap() {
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
                .filter(s -> s % 2 == 0) //過濾偶數, (filter也可以說是個消費者)消費上面的流，request(1); request(1);
//                .log() // 2,4
                .subscribe(); //最終消費者; 他打的request(unbounded)
        //  因為有subscribe先要無限元素 接收到通知後才依序往下傳遞，經過中間操作才過濾
    }
}
