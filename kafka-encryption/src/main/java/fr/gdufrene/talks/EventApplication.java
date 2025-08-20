package fr.gdufrene.talks;

import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.Random;

import javax.crypto.Cipher;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import com.fasterxml.jackson.databind.ObjectMapper;

@SpringBootApplication
@EnableScheduling
public class EventApplication {
	
	public static void main(String[] args) {
		SpringApplication.run(EventApplication.class, args);
	}

	Logger log = LoggerFactory.getLogger(EventApplication.class);

	@Autowired 
	KafkaTemplate<String, byte[]> kafkaTemplate;
	
	@Autowired 
	ObjectMapper mapper;

	@Value("#{T(java.util.Base64).getDecoder().decode(\"${secret.key}\")}")
	byte[] secretKey;
	
	Random rnd = new SecureRandom();

	@Scheduled(fixedDelayString = "20s")
	void sendRandomUser() throws Exception {
		UserData user = UserData.random();
		String message = mapper.writeValueAsString(user);
		
		byte[] iv = new byte[16];
		rnd.nextBytes(iv);
		IvParameterSpec ivSpec = new IvParameterSpec(iv);
		Cipher cipher = Cipher.getInstance("AES/CBC/PKCS5Padding");
		SecretKeySpec key = new SecretKeySpec(secretKey, "AES");
		cipher.init(Cipher.ENCRYPT_MODE, key, ivSpec);
		byte[] data = cipher.doFinal(message.getBytes());

		log.debug( "Data size({}) sent [{}]", message.getBytes().length, HexFormat.of().formatHex(data) );

		ProducerRecord<String, byte[]> producerRecord = new ProducerRecord<String, byte[]>(EdaConfig.TOPIC_NAME, data);
		producerRecord.headers().add("iv", iv);

		kafkaTemplate.send(producerRecord)
			.thenAccept( result -> {
				var meta = result.getRecordMetadata();
				log.info("\ud83d\udce3 user sent to topic({}) on partition({}) at offset({})", 
						meta.topic(), meta.partition(), meta.offset());
			});
	}

	@KafkaListener(id = "my-consumer", topics = EdaConfig.TOPIC_NAME)
	void listen(@Payload byte[] data, @Header("iv") byte[] iv) throws Exception {

		IvParameterSpec ivSpec = new IvParameterSpec(iv);
		Cipher cipher = Cipher.getInstance("AES/CBC/PKCS5Padding");
		SecretKeySpec key = new SecretKeySpec(secretKey, "AES");
		cipher.init(Cipher.DECRYPT_MODE, key, ivSpec);
		String message = new String( cipher.doFinal(data) );
		UserData user = mapper.readValue(message, UserData.class);

		log.info("\u2709\uFE0F received user '{}'", user);
	}

}

@Configuration
class EdaConfig {
	public static final String TOPIC_NAME = "my-users";
	
	@Bean
	public NewTopic topic() {
		return TopicBuilder.name(TOPIC_NAME)
				.partitions(3).replicas(1).build();
	}

}