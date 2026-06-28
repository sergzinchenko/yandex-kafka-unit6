echo "1. Загрузка корневого сертификата Yandex Cloud"
curl --ssl-no-revoke -o YandexInternalRootCA.crt https://storage.yandexcloud.net/cloud-certs/CA.pem
echo "2. Создание truststore для соедениения приложений с YC Kafka Managed Services"
keytool -import -file ./YandexInternalRootCA.crt -alias ca -keystore ./nifi_ssl/YandexCA.jks -storepass ${PASSWORD} -noprompt

