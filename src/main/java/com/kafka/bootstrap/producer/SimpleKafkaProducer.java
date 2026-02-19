package com.kafka.bootstrap.producer;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.Future;

@Slf4j
public class SimpleKafkaProducer {

    private KafkaProducer<String, String> producer;
    private final String topic;
    private final String bootstrapServers;
    private final Properties props;

    public SimpleKafkaProducer(String bootstrapServers, String topic) {
        this.topic = topic;
        this.bootstrapServers = bootstrapServers;
        
        // Prepare properties but don't create producer yet
        this.props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 1);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 60000); // Wait up to 60s for metadata
        
        log.info("Kafka Producer configured (NOT yet initialized)");
        log.info("Bootstrap Servers: {}", bootstrapServers);
        log.info("Target Topic: {}", topic);
        log.info("Producer will be initialized on first send - NO metadata requests yet!");
    }
    
    private synchronized void initializeProducer() {
        if (producer == null) {
            log.info("=".repeat(70));
            log.info("INITIALIZING KAFKA PRODUCER NOW (watch proxy for metadata requests)");
            log.info("=".repeat(70));
            this.producer = new KafkaProducer<>(props);
            log.info("Kafka Producer initialized - metadata will be fetched for topic: {}", topic);
        }
    }

    public void sendMessage(String key, String value) {
        try {
            // Initialize producer on first send
            initializeProducer();
            
            log.info("Preparing to send message to topic: {}", topic);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);
            
            log.info("Sending message (this will trigger metadata fetch for '{}' if not cached)...", topic);
            Future<RecordMetadata> future = producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    log.error("Error sending message to topic {}: {}", topic, exception.getMessage());
                } else {
                    log.info("Message sent successfully!");
                    log.info("  Topic: {}", metadata.topic());
                    log.info("  Partition: {}", metadata.partition());
                    log.info("  Offset: {}", metadata.offset());
                    log.info("  Timestamp: {}", metadata.timestamp());
                }
            });
            
            // Wait for the send to complete
            future.get();
            
        } catch (Exception e) {
            log.error("Failed to send message", e);
        }
    }

    public void close() {
        if (producer != null) {
            producer.close();
            log.info("Kafka Producer closed");
        }
    }

    public static void main(String[] args) {
        // Example usage
        String bootstrapServers = "localhost:9092";
        String topic = "test-topic";
        
        if (args.length >= 2) {
            bootstrapServers = args[0];
            topic = args[1];
        }
        
        log.info("Starting Simple Kafka Producer...");
        log.info("Bootstrap Servers: {}", bootstrapServers);
        log.info("Topic: {}", topic);
        
        log.info("=".repeat(70));
        log.info("STEP 1: Creating producer (watch proxy for initial connections)...");
        log.info("=".repeat(70));
        
        SimpleKafkaProducer producer = new SimpleKafkaProducer(bootstrapServers, topic);
        
        try {
            // Add a delay to clearly separate initialization from sending
            log.info("");
            log.info("=".repeat(70));
            log.info("STEP 2: Waiting 3 seconds before sending messages...");
            log.info("=".repeat(70));
            Thread.sleep(3000);
            
            log.info("");
            log.info("=".repeat(70));
            log.info("STEP 3: Now sending messages (watch for metadata requests)...");
            log.info("=".repeat(70));
            
            log.info("Sending test message...");
            for(int i=1; i<=5; i++) {
                String key = "test-key-" + System.currentTimeMillis();
                String value = "Hello Kafka! Timestamp: " + System.currentTimeMillis();
                producer.sendMessage(key + "-" + i, value + " #" + i);
                Thread.sleep(3000); // Sleep for a bit between messages
            }
            
            log.info("Test message sent successfully!");
            
        } catch (Exception e) {
            log.error("Error in main", e);
        } finally {
            producer.close();
        }
    }
}
