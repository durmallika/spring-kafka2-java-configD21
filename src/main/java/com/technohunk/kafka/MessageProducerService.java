package com.technohunk.kafka;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.util.Date;

@Service
public class MessageProducerService {
	
	//application.properties
	@Value(value = "${general.topic.name}")
    private String topicName;
	
	@Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
	
	int count=0;

	@PostConstruct
	public void produceMessage() throws InterruptedException {
		
		for(int p=0;p<=20;p++) {
			   String message="TechnoHunk00"+count+" : "+new Date();
			   System.out.println((p+1)+"=>>>#########################Sending message is = "+message);
			   kafkaTemplate.send(topicName, message);
			   Thread.sleep(1000);
		}
		
	}
	
}
