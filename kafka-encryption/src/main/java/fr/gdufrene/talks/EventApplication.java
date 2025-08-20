package fr.gdufrene.talks;

import java.security.NoSuchAlgorithmException;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

@SpringBootApplication
@EnableScheduling
public class EventApplication {
	
	public static void main(String[] args) {
		SpringApplication.run(EventApplication.class, args);
	}

	Logger log = LoggerFactory.getLogger(EventApplication.class);

	@Autowired 
	KafkaTemplate<String, UserData> kafkaTemplate;

	@Scheduled(fixedDelayString = "2s")
	void sendRandomUser() throws Exception {
		UserData user = UserData.random();

		kafkaTemplate.send(EdaConfig.TOPIC_NAME, user)
			.thenAccept( result -> {
				var meta = result.getRecordMetadata();
				log.info("\ud83d\udce3 user sent to topic({}) on partition({}) at offset({})", 
						meta.topic(), meta.partition(), meta.offset());
			});
	}

	@KafkaListener(id = "my-consumer", topics = EdaConfig.TOPIC_NAME)
	void listen(UserData user) throws Exception {

		log.info("\u2709\uFE0F received user '{}'", user);
	}

}

@Configuration
class EdaConfig {
	public static final String TOPIC_NAME = "my-users-vault";
	
	@Bean
	public NewTopic topic() {
		return TopicBuilder.name(TOPIC_NAME)
				.partitions(3).replicas(1).build();
	}

    @Bean
    public ConsumerFactory<String, UserData> consumerFactory(KafkaProperties kafkaProperties, SslBundles sslBubles) 
    	throws NoSuchAlgorithmException
    {
    	StringDeserializer keyDeserializer = new StringDeserializer();
    	SecuredObjectDeserializer<UserData> valueDeserializer = new SecuredObjectDeserializer<>(UserData.class);
		return new DefaultKafkaConsumerFactory<String, UserData>(kafkaProperties.buildConsumerProperties(sslBubles),
				keyDeserializer, valueDeserializer);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, UserData> kafkaListenerContainerFactory(ConsumerFactory<String, UserData> consumer) {
        ConcurrentKafkaListenerContainerFactory<String, UserData> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumer);
        return factory;
    }
}