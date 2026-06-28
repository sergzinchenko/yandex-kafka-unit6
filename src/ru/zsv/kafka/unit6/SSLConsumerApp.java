package ru.zsv.kafka.unit6;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;

import io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

/**
 * Kafka SSL Consumer
 */
public class SSLConsumerApp {

    private static String topic;
    private static String bootstrapServers;

    private static final Logger logger = LoggerFactory.getLogger(SSLConsumerApp.class);

    public static void main(String[] args) {
              
        if (args.length < 2) {
            System.out.println("Запуск: java SSLConsumerApp <topic> <bootstrap-servers>");
            System.out.println("Пример: java SSLConsumerApp my-topic rc1a-xxxx.mdb.yandexcloud.net:9091");
            return;
        }

        topic = args[0];
        bootstrapServers = args[1];
        logger.info("Topic: " + topic);
        logger.info("Bootstrap servers: " + bootstrapServers);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "consumer-group-unit6");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");        // Начало чтения с самого начала
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "1");              

        // SSL Configuration with JKS    
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
       
        props.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
        props.put(SaslConfigs.SASL_JAAS_CONFIG, 
                "org.apache.kafka.common.security.plain.PlainLoginModule required " +
                "username=\"unit6consumer\" " +
                "password=\"unit6pass\";");
        props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, "./server/YandexCA.jks"); 
        props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, "unit6pass");       
        props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "JKS");


        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        try {
            consumer.subscribe(Collections.singletonList(topic));
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(10));
                for (ConsumerRecord<String, String> record : records) {
                    logger.info("Получено сообщение: Key={}, Value={}",
                            record.key(), record.value());
                }
                consumer.commitSync();
            }
        } catch (Exception e) {
            logger.error("Ошибка при приёме сообщений", e);
        }
    }
}