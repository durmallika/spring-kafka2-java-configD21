package com.technohunk.kafka.service.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfig 
{
	@Value(value = "${kafka.bootstrapAddress}")
	private String bootstrapAddress;


	// 1. Consume string data from Kafka
	
	@Bean
	public ConsumerFactory<String, String> npconsumerFactory() {
		Map<String, Object> props = new HashMap<>();
		//kafka.bootstrapAddress=localhost:9092
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapAddress);
		props.put(ConsumerConfig.GROUP_ID_CONFIG, "ram500gn");
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, 
				StringDeserializer.class);
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, 
				StringDeserializer.class);
		props.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
		return new DefaultKafkaConsumerFactory<>(props);
	}
	
	@Bean
	public ConcurrentKafkaListenerContainerFactory<String, String> 
								nkafkaListenerContainerFactory() {
		ConcurrentKafkaListenerContainerFactory<String, String> factory 
			= new ConcurrentKafkaListenerContainerFactory<>();
		factory.setConsumerFactory(npconsumerFactory());
		return factory;
	}
	
	
	@Bean
	public ConsumerFactory<String, String> pconsumerFactory() {
		Map<String, Object> props = new HashMap<>();
		//kafka.bootstrapAddress=localhost:9092
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapAddress);
		props.put(ConsumerConfig.GROUP_ID_CONFIG, "ram600gn");
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, 
				StringDeserializer.class);
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, 
				StringDeserializer.class);
		props.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
		return new DefaultKafkaConsumerFactory<>(props);
	}
	
	@Bean
	public ConcurrentKafkaListenerContainerFactory<String, String> 
									pkafkaListenerContainerFactory() {
		ConcurrentKafkaListenerContainerFactory<String, String> factory 
			= new ConcurrentKafkaListenerContainerFactory<>();
		factory.setConsumerFactory(pconsumerFactory());
		return factory;
	}
}
	
