# Проект 8. Эксплуатация Kafka

Три совмещённых узла broker/controller в статическом KRaft-кворуме. Топик `orders` имеет одну партицию, RF=3 и `min.insync.replicas=2`. У каждого узла свой том. Конфигурация брокеров находится в [docker-compose.yml](docker-compose.yml).

## Запуск

На чистом стенде с Docker Compose v2 и Bash:

```bash
git clone https://github.com/aveli-bit/kafka-operations-lab.git
cd kafka-operations-lab
bash experiment.sh
```

Сценарий поднимает кластер, создаёт топик и ACL, проверяет запрещённую запись, принудительно завершает лидера партиции, пишет и читает через оставшиеся узлы, возвращает брокер и собирает метрики. Для отдельного старта используйте `docker compose up -d`. `docker compose down -v` удаляет тома выбранного учебного стенда.

## SASL и ACL

SASL/PLAIN используется для клиентских, межброкерных и контроллерных соединений. `StandardAuthorizer` применяет ACL, а `allow.everyone.if.no.acl.found=false` закрывает доступ по умолчанию. [acl.sh](acl.sh) выдаёт `producer-app` только Write для `orders`, а `analyst` — Read для `orders` и группы `analytics-demo`. Для администрирования и связи узлов предназначен `admin`. В опыте запись выполняется синхронно с `acks=all`. PLAIN со стендовыми паролями работает только в изолированной сети Compose. Для рабочей среды нужен TLS и управление секретами. [Документация SASL Kafka](https://kafka.apache.org/39/security/authentication-using-sasl/)

Фрагменты фактического вывода `ROLLING=1 bash experiment.sh`. Полный лог опубликован как артефакт `experiment`. [Успешный прогон Docker Compose](https://github.com/aveli-bit/kafka-operations-lab/actions/runs/50523854048)

```text
Topic: orders  PartitionCount: 1  ReplicationFactor: 3  Configs: min.insync.replicas=2,unclean.leader.election.enable=false
Topic: orders  Partition: 0  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
write_ack=before_failure
TopicAuthorizationException: Not authorized to access topics: [orders]
killed=broker3
Topic: orders  Partition: 0  Leader: 1  Replicas: 3,1,2  Isr: 1,2
URP orders:
Topic: orders  Partition: 0  Leader: 1  Replicas: 3,1,2  Isr: 1,2
write_ack=during_failure
Read on surviving brokers:
before_failure
during_failure
Topic: orders  Partition: 0  Leader: 1  Replicas: 3,1,2  Isr: 1,2,3
URP orders=0
write_ack=after_recovery
```

## Почему unclean election выключен

Если все реплики из ISR недоступны, выбор отставшей реплики лидером повышает доступность ценой риска потери данных. У нового лидера может отсутствовать хвост журнала, который прежний лидер уже подтвердил. После возврата старые реплики синхронизируются с новым лидером и могут усечь этот хвост. Поэтому в конфигурации и в самом топике задано `unclean.leader.election.enable=false`.

## Rolling upgrade

На отдельном чистом стенде `ROLLING=1 bash experiment.sh` добавляет обновление с Kafka 3.9.1 до 3.9.2. У каждого узла независимо выбирается образ через `BROKER1_VERSION`, `BROKER2_VERSION`, `BROKER3_VERSION`. Остановка и пересоздание сервиса сохраняют именованный том и идентификатор узла.

1. Проверить RF=3, ISR=3, URP=0, доступность трёх узлов, лидера кворума и текущий `metadata.version`. Проверить совместимость версий по release notes.
2. Начать с узлов, которые на старте являются follower контроллера, и оставить исходного лидера кворума последним. На каждом шаге обновлять ровно один совмещённый узел. В кворуме из трёх нужны минимум два доступных контроллера.
3. Пока узел выключен, проверить ISR=2 и выполнить контрольную запись с `acks=all`. При смене лидера клиенту может потребоваться повтор запроса. После запуска новой версии дождаться ISR=3, проверить лидера кворума и только затем переходить к следующему узлу.
4. После всех шагов прочитать контрольные записи, отправленные во время остановок. Для перехода между патчами одной ветки сохранить уровень `metadata.version`. Для перехода с повышением версии метаданных активировать новый уровень отдельным шагом после проверки всего кластера. Проверить допустимость отката до изменения уровня. [Руководство по обновлению Kafka](https://kafka.apache.org/39/getting-started/upgrade/)

Порядок в прогоне — broker2 → broker3 → broker1. В каждом цикле при двух репликах в ISR получено подтверждение записи, после замены образа ISR вернулся к трём. Для всех контейнеров подтверждён образ `apache/kafka:3.9.2`, а `FinalizedVersionLevel` остался `3.9-IV0`. Новое избрание контроллера видно по смене `LeaderId` с 1 на 2.

```text
write_ack=rolling_broker2_down
write_ack=rolling_broker3_down
write_ack=rolling_broker1_down
Read after rolling (includes three writes while nodes were down):
Processed a total of 9 messages
rolling_broker1_down
rolling_broker2_down
rolling_broker3_down
all_checks=passed
```

## Инцидент и метрики

Воспроизводимый инцидент — under-replicated partition после принудительной остановки лидера. В [runbook.md](runbook.md) есть шесть показателей, команды получения, гипотезы и критерии восстановления.

| Показатель | Измерение |
|---|---|
| URP топика `orders` | 1 при падении лидера, 0 после возврата |
| Размер ISR `orders-0` | 3 → 2 → 3 |
| Consumer lag | 6 записей, сохранённый оффсет 2 и конец лога 8 после контрольной нагрузки |
| Диск `/var/lib/kafka/data` | 39% занято, 89 ГБ свободно на файловой системе раннера |
| Задержка подтверждения Produce | 60,60 мс в среднем и 261 мс p95 по 5 контрольным записям |
| KRaft-кворум во время отказа | `LeaderId=1`, `HighWatermark=161`, `MaxFollowerLag=162` |
