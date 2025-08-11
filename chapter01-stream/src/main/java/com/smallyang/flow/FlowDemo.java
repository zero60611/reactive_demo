package com.smallyang.flow;

import java.util.concurrent.Flow;
import java.util.concurrent.SubmissionPublisher;

/**
 * 程式資訊摘要: AFAP<P>
 * 程式內容說明: <P>
 * 程式修改紀錄:<P>
 *
 * @author Eric Yang
 * @version 1.0
 * @date 2025/6/23 上午 11:31
 */
public class FlowDemo {

    //定義流中間操作處理器； 只用寫訂閱者的接口
    // 為了發布數據繼承SubmissionPublisher，發布者方法不用寫因為已經繼承，只要寫訂閱者的
    static class MyProcessor extends SubmissionPublisher<String> implements Flow.Processor<String,String> {

        private Flow.Subscription subscription; //保存綁定關系
        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            System.out.println("processor訂閱綁定完成");
            this.subscription = subscription;
            subscription.request(1); //找上遊要一個數據
        }

        @Override //數據到達，觸發這個回調
        public void onNext(String item) {
            System.out.println("processor拿到數據："+item);
            //再加工
            item += "：哈哈";
            submit(item);//把我加工後的數據發出去
            subscription.request(1); //再要新數據
        }

        @Override
        public void onError(Throwable throwable) {

        }

        @Override
        public void onComplete() {

        }
    }

    /**
     * 1、Publisher：發布者
     * 2、Subscriber：訂閱者
     * 3、Subscription： 訂閱關系
     * 4、Processor： 處理器
     * @param args
     */

    //發布訂閱模型：就是觀察者模式，
    public static void main(String[] args) throws InterruptedException {

        //1、定義一個發布者； 發布數據；
        // SubmissionPublisher：提交數據的一個發布者 SubmissionPublisher<T> implements Publisher<T>
        SubmissionPublisher<String> publisher = new SubmissionPublisher<>();



        //2、定一個中間操作：  給每個元素加個 哈哈 前綴
        MyProcessor myProcessor1 = new MyProcessor();
        MyProcessor myProcessor2 = new MyProcessor();
        MyProcessor myProcessor3 = new MyProcessor();



        //3、定義一個訂閱者； 訂閱者感興趣發布者的數據；
        Flow.Subscriber<String> subscriber = new Flow.Subscriber<String>() {

            private Flow.Subscription subscription;

            @Override //在訂閱時執行這個回調(一旦訂閱開始的時候有感知) 比如   onXxxx：在xxx事件發生時，執行這個事件回調
            public void onSubscribe(Flow.Subscription subscription) {
                System.out.println(Thread.currentThread()+"訂閱開始了："+subscription);
                this.subscription = subscription;
                //從上遊請求一個數據
                subscription.request(1);
            }

            @Override //在下一個元素到達時(新元素到達時有感知)； 執行這個回調；   接受到新數據
            public void onNext(String item) {
                System.out.println(Thread.currentThread()+"訂閱者，接受到數據："+item);

                if(item.equals("p-7")){
                    subscription.cancel(); //取消訂閱
                }else {
                    // 每次處理幾條數據，如果這個沒寫，就不會有下一次
                    subscription.request(1);
                }
            }

            @Override //在錯誤發生時，
            public void onError(Throwable throwable) {
                // 下游感知上游的異常
                System.out.println(Thread.currentThread()+"訂閱者，接受到錯誤信號："+throwable);
            }

            @Override //在完成時
            public void onComplete() {
                System.out.println(Thread.currentThread()+"訂閱者，接受到完成信號：");
            }
        };

        //4、綁定發布者和訂閱者
//        publisher.subscribe(subscriber); // 綁定後，發布者有數據，訂閱者就會拿到，也可以綁定多個訂閱者，比如報紙，多個客戶訂閱之類議題。
        publisher.subscribe(myProcessor1); //此時處理器相當於訂閱者
        myProcessor1.subscribe(myProcessor2); //此時處理器相當於發布者
        myProcessor2.subscribe(myProcessor3);
        myProcessor3.subscribe(subscriber);  //鏈表關系綁定出責任鏈。
        //綁定操作；就是發布者，記住了所有訂閱者都有誰，有數據後，給所有訂閱者把數據推送過去。


//        publisher.subscribe(subscriber);
        // 先訂閱，再發數據，這樣才收的到數據
        for (int i = 0; i < 10; i++) {
            //發布10條數據
            if(i == 5){
                // 拋出上游的異常
//                publisher.closeExceptionally(new RuntimeException("5555"));
            }else {
                publisher.submit("p-"+i);// submit 方法是發布者 發布一些數據
            }
            //publisher發布的所有數據在它的buffer區； 要點進去submit裡面看
            //中斷
//            publisher.closeExceptionally();
        }

        //ReactiveStream
        //jvm底層對於整個發布訂閱關系做好了 異步+緩存區處理 = 響應式系統；

        //發布者通道關閉
        publisher.close();

//        publisher.subscribe(subscriber2);

        //發布者有數據，訂閱者就會拿到
        Thread.sleep(20000);// 不能讓主線程結束，要不然來不及訂閱發布就沒了

    }
}
