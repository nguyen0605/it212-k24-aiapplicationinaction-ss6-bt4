# BÀI 4: Thực hành Tích hợp API Vận chuyển Bất đồng bộ (Technical Learning Prompts)

## 1. Nội dung Prompt học tập kiến thức kỹ thuật nâng cao thiết kế

```text
Hãy đóng vai trò là Senior Java Developer kiêm Chuyên gia lập trình phản ứng (Reactive Programming). Tôi muốn tích hợp API giao hàng của đối tác vận chuyển bên thứ ba vào dự án thương mại điện tử SpeedyCart. Trưởng nhóm yêu cầu tôi sử dụng WebClient (Spring WebFlux) để thực hiện tích hợp bất đồng bộ và Non-blocking nhằm bảo vệ hiệu năng luồng xử lý chính.

Nhiệm vụ của bạn:
1. (Level-based Explanation): Giải thích cơ chế hoạt động bất đồng bộ và Non-blocking của WebClient ở 2 cấp độ:
   - Cấp độ 1 cho người mới bắt đầu: Dùng phép ẩn dụ trực quan trong cuộc sống thực tế (như cách đặt đồ ăn tại nhà hàng).
   - Cấp độ 2 cho Senior Developer: Sử dụng các thuật ngữ chuyên sâu (Event Loop, Reactive Streams, Mono/Flux).
2. (Comparative Analysis): Lập bảng so sánh chi tiết giữa RestTemplate (Blocking) và WebClient (Non-blocking) khi xử lý 10,000 yêu cầu đồng thời về các tiêu chí: Mức tiêu thụ Thread của hệ điều hành, Mức tiêu thụ RAM, và Số lượng kết nối tối đa.
3. (Practical Examples): Viết một class Java Spring Boot DeliveryIntegrationService sử dụng WebClient để gửi thông tin đơn hàng (POST request). 
   - Ràng buộc kỹ thuật: Cấu hình Connection Timeout là 5 giây, có cơ chế tự động Retry 3 lần nếu gặp lỗi sập mạng hoặc Timeout trước khi ném ra ngoại lệ cuối cùng, và ghi log bằng @Slf4j.
```

---

## 2. Minh chứng chạy thực tế (Phản hồi của AI)

```markdown
### Phản hồi từ AI:

#### 1. Giải thích cơ chế bất đồng bộ & Non-blocking của WebClient

* **Cấp độ 1 (Dành cho người mới - Phép ẩn dụ Nhà hàng):**
  - **RestTemplate (Blocking)** giống như một nhà hàng nơi mỗi khách hàng đi kèm một người phục vụ riêng. Người phục vụ nhận món, đi vào bếp và đứng đợi cho đến khi đầu bếp nấu xong món ăn mới mang ra cho khách. Trong lúc đứng đợi, người phục vụ này không thể phục vụ ai khác. Nếu có 100 khách hàng cùng lúc, nhà hàng cần đúng 100 người phục vụ. Khi số khách lên tới 10,000, nhà hàng sẽ hết chỗ và sập do thiếu nhân viên.
  - **WebClient (Non-blocking)** giống như một nhà hàng hiện đại. Chỉ có 1 người phục vụ nhận món của khách 1, gửi vào bếp, và lập tức quay đi nhận món của khách 2, khách 3. Khi đầu bếp nấu xong món của khách 1, chuông báo sẽ reo (Callback Event) và người phục vụ quay lại bưng món đó ra cho khách 1. Nhà hàng chỉ cần rất ít người phục vụ nhưng vẫn có thể đáp ứng cho hàng ngàn khách cùng lúc mà không bị quá tải luồng nhân sự.

* **Cấp độ 2 (Dành cho Senior Developer - Kỹ thuật chuyên sâu):**
  - WebClient hoạt động dựa trên thư viện Project Reactor và cơ chế **Event-driven Loop** của Netty. Khi thực hiện một HTTP request, thay vì block luồng hiện tại để đợi I/O network, WebClient đăng ký một sự kiện (Event) vào **Event Loop** và trả về ngay một **Mono/Flux** đại diện cho dữ liệu tương lai.
  - Luồng CPU (Thread) thực thi được giải phóng ngay lập tức để làm nhiệm vụ khác. Khi Netty nhận được tín hiệu phản hồi từ Socket (OS-level I/O completion event), nó đẩy sự kiện vào hàng đợi của Event Loop. Thread của Event Loop sẽ xử lý callback đó và đẩy dữ liệu về dòng chảy của **Reactive Streams** để Consumer tiêu thụ.

---

#### 2. Bảng so sánh RestTemplate vs WebClient (10,000 requests đồng thời)

| Tiêu chí | RestTemplate (Blocking) | WebClient (Non-blocking) |
| :--- | :--- | :--- |
| **Tiêu thụ OS Thread** | Cực lớn (mỗi request cần 1 thread riêng, tổng 10,000 threads). Dễ dẫn đến cạn kiệt luồng của HĐH. | Cực nhỏ (thường chỉ cần số thread bằng số nhân CPU, ví dụ: 8 - 16 threads). |
| **Mức tiêu thụ RAM** | Rất cao (Mỗi thread tiêu tốn mặc định ~1MB bộ nhớ cho Stack size, 10,000 threads tốn ~10GB RAM). | Rất thấp (Không tốn chi phí quản lý stack của nhiều thread, RAM chỉ dùng để chứa cấu trúc dữ liệu của request). |
| **Số kết nối tối đa** | Bị giới hạn bởi kích thước Thread Pool và tài nguyên RAM của hệ thống. | Cực lớn (chỉ bị giới hạn bởi số lượng cổng Port/File descriptor của Hệ điều hành). |

---

#### 3. Triển khai Java Spring Boot DeliveryIntegrationService

```java
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;
import io.netty.channel.ChannelOption;
import io.netty.handler.timeout.ReadTimeoutHandler;
import io.netty.handler.timeout.WriteTimeoutHandler;
import reactor.netty.http.client.HttpClient;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
public class DeliveryIntegrationService {

    private final WebClient webClient;

    public DeliveryIntegrationService(WebClient.Builder webClientBuilder) {
        // Cấu hình HttpClient Netty với Connection Timeout 5 giây
        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, 5000) // 5s connection timeout
                .doOnConnected(conn -> conn
                        .addHandlerLast(new ReadTimeoutHandler(5, TimeUnit.SECONDS))
                        .addHandlerLast(new WriteTimeoutHandler(5, TimeUnit.SECONDS)));

        this.webClient = webClientBuilder
                .baseUrl("https://api.vanchuyen.com")
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .build();
    }

    public Mono<String> syncOrderToDeliveryPartner(OrderDto orderDto) {
        log.info("Bắt đầu gửi bất đồng bộ đơn hàng {} sang đối tác vận chuyển", orderDto.getOrderId());

        return this.webClient.post()
                .uri("/v1/orders/sync")
                .bodyValue(orderDto)
                .retrieve()
                .bodyToMono(String.class)
                // Cấu hình cơ chế tự động Retry 3 lần khi gặp lỗi mạng/timeout
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
                        .filter(throwable -> {
                            log.warn("Đồng bộ lỗi, đang thử lại... Chi tiết lỗi: {}", throwable.getMessage());
                            return true; // Thử lại với mọi loại exception
                        })
                        .onRetryExhaustedThrow((spec, signal) -> {
                            log.error("Đã thử lại 3 lần thất bại. Không thể đồng bộ đơn hàng {}", orderDto.getOrderId());
                            return new RuntimeException("Đồng bộ đơn hàng thất bại hoàn toàn sau 3 lần retry: " + signal.failure().getMessage());
                        }))
                .doOnSuccess(response -> log.info("Đồng bộ đơn hàng {} thành công. Phản hồi: {}", orderDto.getOrderId(), response));
    }
}
```
```
