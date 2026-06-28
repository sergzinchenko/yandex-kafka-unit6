package ru.zsv.kafka.unit6;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.config.SaslConfigs;

import org.apache.kafka.common.serialization.StringSerializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer;
import io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializerConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.Properties;
import java.util.UUID;
import java.util.Iterator;

/**
 * Kafka SSL Producer
 */
public class SSLProducerApp {

    private static String topic;
    private static String jsonFileName;
    private static String bootstrapServers;
    private static String schemaRegistryUrl;

    private static final Logger logger = LoggerFactory.getLogger(SSLProducerApp.class);

    private static final Properties initJsonProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaJsonSchemaSerializer.class.getName());
        props.put(KafkaJsonSchemaSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);

        // SSL Configuration with JKS    
        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SASL_SSL");
       
        props.put(SaslConfigs.SASL_MECHANISM, "PLAIN");
        props.put(SaslConfigs.SASL_JAAS_CONFIG, 
                "org.apache.kafka.common.security.plain.PlainLoginModule required " +
                "username=\"unit6producer\" " +
                "password=\"unit6pass\";");
        props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, "./server/YandexCA.jks"); 
        props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, "unit6pass");       
        props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "JKS");
        return props;
    }

    public static void main(String[] args) {
        
        if (args.length < 4) {
            System.out.println("Запуск: java SSLProducerApp <topic> <json-file> <bootstrap-servers> <registry-servers>");
            System.out.println("Пример: java SSLProducerApp my-topic car-events.json rc1a-xxxx.mdb.yandexcloud.net:9091 http://rc1a-xxxx.mdb.yandexcloud.net:8081");
            return;
        }

        topic = args[0];
        jsonFileName = args[1];
        bootstrapServers = args[2];
        schemaRegistryUrl = args[3];
        logger.info("Topic: " + topic);
        logger.info("Json file: " + jsonFileName);
        logger.info("Bootstrap servers: " + bootstrapServers);
        logger.info("Registry servers: " + schemaRegistryUrl);

        JsonNode root;
        ObjectMapper mapper = new ObjectMapper();
        // Поддержка data time
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

        try {
            root = mapper.readTree(new File(jsonFileName));
            if (!root.isArray()) 
                throw new IllegalArgumentException(jsonFileName + " не содержит массив объектов");
        }
        catch (Exception e) {
            logger.error("Ошибка парсинга json-файла: ", e);
            e.printStackTrace();
            return;
        }    
        Iterator<JsonNode> it = root.elements();
        try (KafkaProducer<String, CarEvent> producer = new KafkaProducer<>(initJsonProducer())) {
            while (it.hasNext()) {
                JsonNode item = it.next();
                logger.info("Прочитано из файла: item={}", item);
                CarEvent value = mapper.convertValue(item, CarEvent.class);
                String key = "key-" + value.getEvent_id();
                logger.info("Отправка сообщения: key={}, value={}", key, value);
                ProducerRecord<String, CarEvent> record = new ProducerRecord<>(topic, key, value);
                producer.send(record, (metadata, exception) -> {
                    if (exception == null) {
                        logger.info("Успешно");
                    } else {
                        logger.error("Ошибка при отправке: ", exception);
                        exception.printStackTrace();
                    }
                });
                Thread.sleep(600);
            }
            producer.flush();
        } catch (Exception e) {
            logger.error("Ошибка продьюсера: ", e);
            e.printStackTrace();
        }
    }
}