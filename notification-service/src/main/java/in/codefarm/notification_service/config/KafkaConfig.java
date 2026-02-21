package in.codefarm.notification_service.config;

import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
import org.springframework.kafka.retrytopic.RetryTopicConfigurationBuilder;

public class KafkaConfig {

    @Bean
    RetryTopicConfiguration retryTopicConfiguration(
            KafkaTemplate<String, String> template) {

        return RetryTopicConfigurationBuilder
                .newInstance()
                .fixedBackOff(1000)   // 5 seconds
                .maxAttempts(4)
                .create(template);
    }

    //exponential backoff
//    @Bean
    RetryTopicConfiguration retryTopicConfiguration1(
            KafkaTemplate<String, String> template) {

        return RetryTopicConfigurationBuilder
                .newInstance()
                .exponentialBackoff(5000, 2.0, 60000)
                .maxAttempts(4)
                .create(template);
    }
}
