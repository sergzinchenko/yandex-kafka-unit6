## Getting Started
Тестовое задание Яндекс-Практикум по теме "Модуль 6. Kafka в production и интеграция Kafka с Big Data экосистемой"
Результат содержит:
  Задание 1. Кластер Yandex Cloud Kafka Managed Services
    1.1 Настройки кластера Yandex Cloud Kafka Managed Services в формате terraform
    1.2 Конфигурацию топика unit6topic с json-схемой значений car-event-shema.json
    1.3 Исходные тексты продьюсера и консьюмера, а также скрипты их использования для windows
    1.4 Скриншоты логов (01-xxx...12-yyy)  
  Задание 2. Интеграция с Ni-Fi  
    1.1 Конфигураця SSL для содинения NiFi с YC Kafka Managed Services
    1.2 Скриншоты настроек и логов (13-nnn...21-zzz)
## Folder Structure
    - 'data': (данные для продьюсера в задании 1)  
         car-events.json                     - JSON - файл с массивом записей демо-данных
    - 'lib': (необходимые библиотеки java: клиент Kafka, сериализация JSON и вспомогательные)
        cel-tools-0.5.2.jar                       
        guava-33.3.1-jre.jar                      
        jackson-annotations-2.20.jar              
        jackson-core-2.20.1.jar                   
        jackson-databind-2.20.1.jar               
        jackson-datatype-guava-2.19.2.jar         
        jackson-datatype-jdk8-2.19.2.jar          
        jackson-datatype-joda-2.19.2.jar          
        jackson-datatype-jsr310-2.19.2.jar        
        jackson-datatype-protobuf-0.9.18.jar      
        jackson-module-parameter-names-2.19.2.jar 
        joda-time-2.12.6.jar                      
        json-20260522.jar                         
        json-sKema-0.28.0.jar                     
        kafka-clients-3.9.2.jar                   
        kafka-json-schema-provider-7.9.6.jar      
        kafka-json-schema-serializer-7.9.6.jar    
        kafka-schema-registry-client-7.9.6.jar    
        kafka-schema-rules-7.9.6.jar              
        kafka-schema-serializer-7.9.6.jar         
        mbknor-jackson-jsonschema_2.13-1.0.39.jar 
        org.everit.json.schema-1.5.1.jar          
        scala-library-2.13.18.jar                 
        slf4j-api-1.7.36.jar                      
        slf4j-simple-1.7.36.jar                   
                   
    - 'screens': (Скриншоты)
        01_YC_Kafka-Console.JPG                         - Yandex Cloud Console: обзор созданного Kafka Managed Service [Задание 1 и 2]          
        02_YC_Kafka-UI-brokers.JPG                      - Kafka UI: Список брокеров [Задание 1 и 2]       
        03_YC_Kafka-UI-topic.JPG                        - Kafka UI: Список топиков [Задание 1 и 2]       
        04_YC_Kafka-UI-schema.JPG                       - Kafka UI: JSON-схема назначенная топику unit6topic [Задание 1]        
        05_YC_Kafka-UI-ACL-admin.JPG                    - Kafka UI: Обзор полномочий пользователя schema-admin [Задание 1]         
        06_YC_Kafka-UI-ACL-app.JPG                      - Kafka UI: Обзор полномочий пользователей unit6producer и unit6consumer [Задание 1 и 2]        
        07_User_Console-subjects.JPG                    - Консоль пользователя: результат "curl http://localhost:8081/subjects" [Задание 1]       
        08_User_Console-subject-versions.JPG            - Консоль пользователя: результат "curl -X GET http://localhost:8081/subjects/<название_схемы>/versions" [Задание 1]        
        09_YC_Kafka-UI-topic-messages.JPG               - Kafka UI: Обзор содержимого топика unit6topic [Задание 1]       
        10_User_App-producer.JPG                        - Продьюсер: Приложение Java, отправка сообщений из файла data\car-events.json в топик unit6topic [Задание 1]        
        11_User_App-consumer.JPG                        - Консьюмер: Приложение Java, получение сообщений из топика unit6topic [Задание 1]       
        12_User_Shell-topics.JPG                        - Консоль пользователя: результат "kafka-topics.sh --describe" [Задание 1]        
        13_NiFi_SSL-to-yc-kafka.JPG                     - NiFi UI: Настройка SSL для соединения с YC Kafka Managed Services [Задание 1]       
        14_NiFi_Flow.JPG                                - NiFi UI: Обзор Flow [Задание 2]        
        15_NiFi_Flow-InvokeHTTP.JPG                     - NiFi UI: Настройка процессора InvokeHTTP для считывания случайной цитаты [Задание 2] 
        16_NiFi_Flow-PublishKafkaRecord_2_0.JPG         - NiFi UI: Настройка процессора для отправки сообщений в Kafka [Задание 2] 
        17_YC_Kafka-UI-topicNiFi-messages.JPG           - Kafka UI: Обзор сообщений в топике unit6nifi [Задание 2] 
        18_YC_Kafka-Console-ACL-NiFi-OnlyProduce.JPG    - Yandex Cloud Console: обзор ACL (нет доступа на считывание из топика unit6nifi) [Задание 2]  
        19_User_App-consumer-NiFi-NoAuthirized.JPG      - Консьюмер: Приложение Java, неудачное получение сообщений из топика unit6nifi [Задание 2] 
        20_YC_Kafka-Console-ACL-NiFi-Consumer.JPG       - Yandex Cloud Console: обзор ACL (есть доступ у unit6consumer на считывание из топика unit6nifi) [Задание 2] 
        21_User_App-consumer-NiFi-success.JPG           - Консьюмер: Приложение Java, успешное получение сообщений из топика unit6nifi [Задание 2] 

    - 'server': Скрипты и конфигурации для тестирования Системных и прикладных настроек Kafka (согласно заданию)
        .env                                            - Переменные окружения (BS_SERVER,REGITRY_URL,PASSWORD)
        admin.properties                                - Конфигурация для вызова команд с правами администратора Kafka
        add-schema.sh                                   - bash - скрипт для назначения json-схемы топику
        car-event-schema.json                           - тело демо-json-схемы с экранированием специсомволов для консольного вызова
        create-jks.sh                                   - Скрипт создания trustedstore 
        docker-compose.yml                              - Конфигурация NiFi контейнера Docker Compose
        schow-schema.sh                                 - bash - скрипт для реализации "curl http://localhost:8081/subjects" и "curl -X GET http://localhost:8081/subjects/<название_схемы>/versions" [Задание 1] 
        YandexInternalRootCA.crt                        - Корневой сертификат Ynadex Cloud
        yc_kafka_managed_service_terraform.cfg          - Terraform-файл c конфигурацией Yandex Cloud Kafka Managed Services
        - 'nifi_ssl': (SSL папка для контейнера Nifi)
              YandexCA.jks                              - JKS Trustedstore для подключения NiFi к Yandex Cloud Kafka Managed Services

    - 'src':
              CarEvent.java                             - Демо-сущность (Событие состояния автомобиля: продажа, аренда и т.п). Описана в json-схеме car-event-schema.json
              SSLConsumerApp.java                       - Java-приложение (Java 8) для отправки сообщений в Yandex Cloud Kafka Managed Services - считывание заисей из массива в файле data/car-events.json
    
              SSLProducerApp.java                       - Java-приложение (Java 8) для приема сообщений из Yandex Cloud Kafka Managed Services
       
## Инструкции по развертыванию и тестированию
Задание 1.
1. В Yandex Cloud Console: создать Kafka Managed Services с конфигурацией из yc_kafka_managed_service_terraform.cfg (см 01_YC_Kafka-Console.JPG). Минимальная конфигурация с 3-мя брокерами согласно заданию 1 (см 02_YC_Kafka-UI-brokers.JPG)
2. В Yandex Cloud Console: создать Kafka Managed Services Создать топик unit6topic (см 03_YC_Kafka-UI-topic.JPG).  
3. В Yandex Cloud Console: создать пользователей schema-admin, unit6producer и unit6consumer (см 05_YC_Kafka-UI-ACL-admin.JPG,06_YC_Kafka-UI-ACL-app.JPG)
4. В консоли рабочей станции: с помощью команды server/add-schema.sh назначит json-схему car-event-schema.json топику unit6topic (см 04_YC_Kafka-UI-schema.JPG).
5. В консоли рабочей станции: верифицировать назначение схемы с помощью команды server/show-schema.sh (см 07_User_Console-subjects.JPG,08_User_Console-subject-versions.JPG)   
6. В консоли рабочей станции: запустить приложение для SSLProducerApp с параметрами (см 10_User_App-producer.JPG): 
                unit6topic 
                /data/car-events.json
                rc1a-aq7gpeieu6u2ovaa.mdb.yandexcloud.net:9091
                http://rc1a-aq7gpeieu6u2ovaa.mdb.yandexcloud.net:8081
    Пример записи из файла /data/car-events.json
      {
        "event_id": "3c4e5f6a-7b8c-4d9e-8f10-1234567890ab",
        "event_type": "car_rented",
        "event_time": "2026-06-24T12:30:00Z",
        "car": {
          "vin": "WVWZZZ1JZXW000002",
          "make": "Volkswagen",
          "model": "Passat",
          "year": 2020,
          "color": "silver",
          "body_type": "wagon",
          "fuel_type": "hybrid",
          "mileage_km": 58700
       },
        "owner": {
          "owner_id": "owner-2002",
          "full_name": "Мария Смирнова"
        }
      }
7. В консоли рабочей станции: запустить приложение для SSLConsumerApp с параметрами (см 11_User_App-consumer.JPG):
                unit6topic 
                rc1a-aq7gpeieu6u2ovaa.mdb.yandexcloud.net:9091
8. В консоли рабочей станции: проверить состояние топика с помощью команды bash "kafka-topics.sh --command-config admin.properties --describe unit6topic --bootstrap-server rc1a-aq7gpeieu6u2ovaa.mdb.yandexcloud.net:9091" (см 12_User_Shell-topics.JPG)

Задание 2.
1. В Yandex Cloud Console: создать Kafka Managed Services Создать топик unit6nifi и назначить права unit6producer (см 18_YC_Kafka-Console-ACL-NiFi-OnlyProduce.JPG)
2. В консоли рабочей станции: На основе server/docker-compose.yml создать контейнер Nifi
2. В NiFi UI: в системном разделе NiFi Controller Settings настроить StandardRestrictedSSLContextService (см 13_NiFi_SSL-to-yc-kafka.JPG)
3. В NiFi UI: создать демо-flow (см 14_NiFi_Flow.JPG), в котором каждые 60 сек NiFi обращается к сервису https://api.api-ninjas.com/v2/randomquotes?categories=success,wisdom за случайной цитатой в формате json.
    Пример:
        [
            {
                "quote":"You must endure long enough to be victorious.",
                "author":"Lailah Gifty Akita",
                "work":"Think Great: Be Great!",
                "categories":[
                    "inspirational",
                    "wisdom",
                    "success",
                    "courage"
                ]
            }
        ]
4. В NiFi UI: для обращения к сервису цитат настроить процессор HTTPInvoke (см 15_NiFi_Flow-InvokeHTTP.JPG)
5. В NiFi UI: для обращения к Kafka настроить PublishKafkaRecord_2_0 (см 16_NiFi_Flow-PublishKafkaRecord_2_0.JPG)
6. В NiFi UI: стартовать все процессоры, подождать пока в Kafka будет передано несколько цитат. Формат json сохраняется (значение как строка, см 17_YC_Kafka-UI-topicNiFi-messages.JPG)
7. В консоли рабочей станции: запустить приложение для SSLConsumerApp с параметрами (см 19_User_App-consumer-NiFi-NoAuthirized.JPG):
                unit6nifi 
                rc1a-aq7gpeieu6u2ovaa.mdb.yandexcloud.net:9091   
   Убедиться что консьюмер не может получить данные из топика
8. В Yandex Cloud Console: добавить в Kafka Managed Services в топике unit6nifi права unit6consumer (см 20_YC_Kafka-Console-ACL-NiFi-Consumer.JPG)  
9. В консоли рабочей станции: запустить приложение для SSLConsumerApp с параметрами (см 21_User_App-consumer-NiFi-success.JPG):
                unit6nifi 
                rc1a-aq7gpeieu6u2ovaa.mdb.yandexcloud.net:9091   
   Убедиться что консьюмер успешно получает данные из топика unit6nifi

!!! Остановить созданный экземпляр Kafka Manager Service                
