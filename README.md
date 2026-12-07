# Temporal Work API

Standalone Java-воркер для YAML DSL из Python-проекта. Temporal-тип
`YamlConfiguredWorkflow` принимает тот же JSON `WorkflowInput`. Результат сохраняет
поля `success`, `data`, `results`, `wait_results` и `context`. Запрос `get_progress`
возвращает состояние текущего исполнения.

## Сборка и демо

Для сборки нужен JDK 21. Gradle Wrapper загружает Gradle 9.3.1 при первом запуске.
`./gradlew build` собирает JAR и запускает тесты с локальными HTTP и gRPC-заглушками
и встроенным Temporal. Для запуска демо нужен доступный Temporal.

```bash
./gradlew build
sh examples/package-release.sh
```

Запустите демонстрационный HTTP-сервис и Worker в отдельных терминалах из корня проекта.

```bash
python3 -m http.server 8990 --bind 127.0.0.1 --directory examples
```

```bash
java -jar worker/build/libs/worker-0.1.0.jar validate build/demo-release/release.yaml
java -jar worker/build/libs/worker-0.1.0.jar worker build/demo-release/release.yaml
```

```bash
java -jar worker/build/libs/worker-0.1.0.jar start build/demo-release/release.yaml demo-1 examples/context.json
java -jar worker/build/libs/worker-0.1.0.jar result build/demo-release/release.yaml demo-1
```

`start` возвращает идентификаторы после подтверждения запуска. `result` ждёт итог.
Команда `progress <release.yaml> <workflow-id>` читает `get_progress`, а
`signal <release.yaml> <workflow-id> <signal-name> [payload.json]` отправляет сигнал
выбранному исполнению. `compile <scenario.yaml> [context.json]` печатает
сериализуемый снимок DSL и дочерних сценариев без подключения к Temporal.

Все команды `worker.jar` принимают `--log-level <info|debug|error>`.
По умолчанию используется `info`. Уровень `debug` добавляет детали загрузки
сценария и плагинов и stack trace при ошибке запуска. Уровень `error`
оставляет сообщения об ошибках. Логи идут в stderr, команды с JSON-ответом
пишут результат в stdout.

Полный сценарий создания, оплаты и печати с проверкой на Java и Python
описан в [examples/policy](examples/policy/README.md).

## Spring Boot сервис Worker

Откройте Gradle-проект в IntelliJ и запустите
`dev.temporalwork.worker.WorkerApplication` из модуля `worker`.
Рабочий каталог для примеров — корень репозитория.

В конфигурации запуска задайте `WORKER_ACTIVITY_LIBRARY`, например
`examples/policy/worker-library.yaml`, и `TEMPORAL_ADDRESS`, например
`127.0.0.1:7233`. В IntelliJ задайте `WORKER_ACTIVITY_LIBRARY` в
Environment variables конфигурации запуска `WorkerApplication` и
перезапустите сервис. Пакеты с активностями содержат настройки операций,
а JAR-файлы PF4J берутся из этого профиля. Задача `./gradlew build`
собирает JAR-файлы плагинов, на которые ссылается профиль из примера.
По умолчанию Swagger доступен по адресу
[Swagger UI](http://127.0.0.1:8071/swagger/index.html).

- **Пустой worker.** Оставьте `WORKER_SCENARIO_ZIP` пустым. В Swagger вызовите
  `POST /api/v1/scenario/package` и выберите ZIP в multipart-поле `file`.
- **Старт с ZIP.** Задайте путь в `WORKER_SCENARIO_ZIP` или свойство
  `worker.scenario.zip`. Сервис установит пакет при старте.
- **Перезапуск.** Укажите `WORKER_SCENARIO_STATE_DIR`, чтобы worker
  сохранял пакет после загрузки по HTTP и восстанавливал его при запуске.
  Для нескольких экземпляров на одной машине задайте отдельный каталог
  состояния и порт каждому worker.

| Запрос | Что показывает |
| --- | --- |
| `GET /health/live` | HTTP-процесс запущен |
| `GET /health/ready` | Сценарий загружен, Temporal доступен |
| `GET /api/v1/scenario` | Исходный YAML сценария |
| `GET /api/v1/activities` | Загруженные Activity |
| `GET /api/v1/configuration` | Очереди, плагины, привязки, темы публикации и параметры без секретов |
| `GET /api/v1/dependencies` | Temporal, TCP-доступность подключений, метаданные Kafka и JetStream |
| `POST /api/v1/workflows` | Запуск экземпляра процесса по `workflow_id` и `context` |

TCP-доступность подключения проверяет транспорт. Kafka и JetStream
запрашивают метаданные топиков и стримов. Для Core NATS отображается
подключение к брокеру, поскольку subject не регистрируется заранее.
На loopback новая загрузка работает без токена. При внешнем bind
задайте `WORKER_LOAD_TOKEN` и используйте Authorize в Swagger.

Параметры worker можно задавать в Spring Boot через переменные окружения,
`application.yml` или аргументы `--worker.*`. Например,
`worker.activity.library` соответствует `WORKER_ACTIVITY_LIBRARY`,
а `worker.scenario.zip` соответствует `WORKER_SCENARIO_ZIP`.
Ошибки API возвращаются в JSON с полем `error`. Для запуска workflow
сервис принимает JSON до 1 МиБ. Для загрузки релиза через Swagger
передайте ZIP до 24 МиБ в multipart-поле `file`.

Gradle-задача `:worker:bootJar` собирает `worker-service-0.1.0.jar`.
Dockerfile использует этот артефакт. Старый `:worker:shadowJar`
собирает CLI для менеджера и существующих скриптов.

## Запуск отдельного сценария из ZIP

Передайте архив из редактора и путь к профилю локальной библиотеки PF4J.
Для процессов полиса можно использовать `examples/policy/worker-library.yaml`
в корне этого проекта. Пути JAR, ресурсов и файлов настроек в профиле
считаются относительно самого профиля.

```sh
WORKER_ACTIVITY_LIBRARY="$PWD/examples/policy/worker-library.yaml" \
TEMPORAL_ADDRESS=127.0.0.1:7233 \
java -jar worker/build/libs/worker-0.1.0.jar worker /path/to/create-policy-worker-v1.zip --http-port 8071
```

Запустите такой же процесс для каждого используемого подпроцесса из ZIP
той же сохранённой версии. Назначьте отдельный `--http-port` для каждого
процесса воркера либо используйте `0` для автоматического выбора. Очереди
уже записаны в ZIP. Если сценарии передают друг другу файловые артефакты,
задайте общий `TEMPORAL_ARTIFACT_DIR` для соответствующих воркеров.

Для загрузки в уже работающий пустой worker используйте
`POST /api/v1/scenario/import` с `Content-Type: application/zip` и настроенным
`WORKER_LOAD_TOKEN`. Точка входа и очередь извлекаются из ZIP. После
`GET /health/ready` запустить экземпляр можно через `POST /api/v1/workflows`
с JSON `{"workflow_id":"example-1","context":{}}` и тем же заголовком
`Authorization: Bearer …`.

## REST воркера

Воркер использует Java 21, Spring Boot MVC и PF4J. Без аргумента файла
он стартует с пустым реестром активностей. Readiness возвращает HTTP 503,
пока сценарий не загружен и воркер не подключился к Temporal.

```sh
java -jar worker/build/libs/worker-0.1.0.jar worker --http-port 8071
java -jar worker/build/libs/worker-0.1.0.jar worker build/policy-services/create.yaml --http-port 8071
```

| Метод | Путь | Ответ |
|---|---|---|
| GET | `/health/live` | Процесс принимает HTTP |
| GET | `/health/ready` | Загружен релиз, poller запущен, Temporal доступен |
| GET | `/info` | Состояние воркера, очередь и namespace |
| GET | `/api/v1/scenario` | YAML загруженного сценария |
| GET | `/api/v1/activities` | Имена загруженных Activity |
| POST | `/api/v1/scenario` | Активация релиза в пустом воркере |

Вариант загрузки через REST. Задайте при запуске воркера
`WORKER_LOAD_TOKEN` и `WORKER_ALLOWED_PLUGIN_SHA256` со списком разрешённых
SHA-256 JAR через запятую. Вариант ZIP переносит манифест, сценарий,
ресурсы и плагины одним запросом.

```sh
curl --fail-with-body -X POST 'http://127.0.0.1:8071/api/v1/scenario?manifest=release.yaml' \
  -H "Authorization: Bearer $WORKER_LOAD_TOKEN" \
  -H 'Content-Type: application/zip' --data-binary @release.zip
```

Для YAML используется `Content-Type: application/yaml`. Передайте манифест,
который ссылается на файлы в локальном каталоге `WORKER_RELEASE_ROOT`, доступном воркеру для записи.
`GET /api/v1/scenario` возвращает сам DSL. При настроенном токене этот
запрос также принимает Bearer-заголовок. Повторная активация возвращает 409.

Лог-уровень задаётся `WORKER_LOG_LEVEL` или `--log-level` со
значениями `info`, `debug`, `error`. По умолчанию вывод идёт в
stderr. `GRAYLOG_GELF_URL` включает отправку в Graylog по GELF HTTP.
`OTEL_EXPORTER_OTLP_ENDPOINT` включает экспорт по OTLP. События workflow
содержат `workflow_id`, `run_id`, `root_workflow_id`,
`parent_workflow_id` и `child_workflow_id` для поиска по родительским
и дочерним запускам. В спанах Activity есть ID выполнения, ID активности,
номер попытки и очередь.

## Соседние проекты

- [Scenario CRUD и Swagger](../scenario-crud-poc/README.md)
- [Pusher и Pooler](../temporal-process-api/README.md)

## Релиз и плагины

В релиз входят `release.yaml`, файлы сценариев, JAR и ресурсы плагинов. Формат показан
в `examples/release-template.yaml`. `scenario` требуется команде `start`. Worker,
который получает `WorkflowInput` от Python API, может запуститься по конфигурации
плагинов и `bindings` без локального сценария.

- `plugins` связывает `Plugin-Id`, версию и SHA-256 с файлом JAR. Воркер загружает
  указанные JAR через PF4J и проверяет совместимость до регистрации Activities.
- `bindings` сопоставляет имена Activities из сценария с версиями записей `catalog`.
  Запись каталога указывает `plugin`, `kind` и параметры операции. Ключ `result-key`
  оборачивает ответ в поле, доступное через `output` существующего DSL.
- `connections` задаёт окружение для провайдеров. Секреты можно указать ссылками
  на переменные окружения, например `bearer-token-env` для HTTP.
- `schemas` содержит JSON Schema Draft 2020-12. Внутри отдельной схемы доступны
  локальные `$ref`. HTTP и gRPC могут проверять запрос и ответ, ремапер проверяет
  оба конца преобразования, публикация может проверять сообщение.
- `queue-overrides` переопределяет имена дочерних очередей при компиляции релиза.
  `activity-queue-overrides` направляет именованные Activity в отдельные Task Queue.
  `TEMPORAL_ADDRESS` и `TEMPORAL_NAMESPACE` переопределяют подключение к Temporal.

Сборку собственного JAR можно взять из любого `activity-*` модуля. Расширение с
`@Extension` реализует `ActivityProvider`, а обработчик получает JSON-контекст
и данные исполнения Activity. `activity-plugin-api`, PF4J и Jackson предоставляет
хост. Закрытие Worker даёт время текущим задачам завершиться, затем закрываются
обработчики и останавливаются плагины.

## Провайдеры

| `kind` | Основные поля каталога | Поля подключения |
|---|---|---|
| `http` | `method`, `url`, `path-params`, `params`, `headers`, `data`, `request-schema`, `response-schema`, `request-timeout-seconds` | `base-url`, `connect-timeout-seconds`, `bearer-token-env` |
| `remap` | `input`, `source-schema`, `target-schema`, `fields` или `transform-file` | |
| `mail` | `message` или `message-transform` | `delivery`, `host`, `port`, `from`, `to`, ссылки на значения окружения |
| `grpc` | `descriptor-set`, `service`, `method`, `request`, `request-schema`, `response-schema`, `deadline-ms` | `target`, `plaintext` |
| `kafka.publish` | `topic`, `key`, `payload`, `headers`, `event-id`, `message-schema`, `publish-timeout-ms` | `bootstrap-servers`, `security-protocol`, `sasl-mechanism`, `sasl-jaas-env` |
| `nats.publish` | `subject`, `mode`, `payload`, `headers`, `event-id`, `message-schema`, `publish-timeout-ms` | `servers`, `connect-timeout-seconds`, `token-env` |
| `rabbitmq.publish` | `exchange`, `routing-key`, `payload`, `headers`, `publish-timeout-ms`, `persistent` | `host`, `port`, `virtual-host`, `tls`, ссылки на переменные окружения |
| `redis` | `command`, `key`, `value`, `format`, `ttl-seconds`, `result-key` | `servers`, `redis-mode`, `database`, `tls`, `timeout-ms`, ссылки на переменные окружения |

Для почты задайте транспорт в каталоге операций.

```yaml
SendPolicyMail@1:
  plugin: activity-mail
  kind: mail
  transport:
    delivery: smtp
    host: smtp.gmail.com
    port: 587
    security: starttls
    username: user@example.invalid
    password: "example-app-password"
```

Данные письма задаются на шаге и могут ссылаться на контекст процесса.

```yaml
- type: sequential
  activity: SendPolicyMail
  config:
    message:
      from: ctx.mail.from
      to: ctx.mail.to
      subject: "Notify. Create Policy ID:{{ctx.policy_id}}"
      text: "Файл во вложении"
      attachments:
        - ctx.data.pdf_file
```

Тело и вложения относятся к содержимому письма. Логин и пароль SMTP входят в конфигурацию операции и сохраняются в ZIP. При ошибке SMTP worker сохраняет EML. Существующие
операции с `connection`, `message` или `message-transform` поддерживаются.
При переходе на `transport` передайте `from` и `to` через вход шага
или верните их из `message-transform`.

RabbitMQ публикует с подтверждением брокера. Для публикации через default
exchange оставьте `exchange` пустым и передайте имя очереди в `routing-key`.
Redis поддерживает `get` и `set` в standalone и Redis Cluster. Для операций
записи TTL задаётся вместе со значением. Redis Cluster маршрутизирует команду
по ключу и работает с базой 0.

HTTP поддерживает `items` и `items-transform` для серии запросов, `response-transform`
для подготовки результата, `multipart` для форм и `response-file` для двоичных ответов.
[Пример на существующих сервисах](examples/policy/JAVA_SERVICES.md) показывает эти
поля вместе с JSON-ремаперами и Mail.

В каталоге HTTP сохранены старые поля `path`, `query` и `body`.
`ctx.*` в параметрах операций ссылается на контекст. Ремапер сопоставляет JSON Pointer
источника с указателем поля результата. Он поддерживает `from`, `default`, `required`
и преобразования `string`, `integer`, `number` и `boolean`. В целевом объекте можно
создавать вложенные поля. Массивы переносятся как значения.

Для gRPC нужен бинарный дескриптор, сгенерированный с `protoc --include_imports`,
и unary-метод. По умолчанию используется TLS. Kafka ждёт подтверждение публикации
`acks=all` и возвращает partition и offset. JetStream ждёт `PubAck` и передаёт
`event_id` как ID сообщения. В режиме Core NATS выполняется `flush` соединения.
Путь входящих событий проходит через отдельные сервисы и outbox.

## Совместимость и контейнер

Поддерживаются `sequential`, `parallel`, `conditional`, `wait`, `goto` и `subflow`
с ожиданием результата Child. Как и в текущем Python DSL, `wait` регистрируется
в верхнеуровневом списке шагов, а переходы разрешаются по именам верхнеуровневых
шагов. При запуске существующего сценария сопоставьте имена Activities в `bindings`.
В частности, для ветки ошибки из текущего `print-policy.yaml` понадобится
привязка `SendErrorMattermostNotification`.

Разворачивайте первые Java-исполнения на собственных очередях. Совместимость
запуска и JSON-контракта проверяется отдельно от replay историй Python.

Для запуска сервиса в контейнере см. параметры Spring Boot сервиса выше.

## Восстановление установленного ZIP

Для worker, который принимает релиз по HTTP, задайте
`WORKER_SCENARIO_STATE_DIR` отдельным постоянным каталогом. После успешной
установки worker сохраняет `installed.zip` и загружает его при перезапуске.
Для запуска с файлом задайте `WORKER_SCENARIO_ZIP` и храните этот ZIP на
постоянном диске. `GET /info` показывает очередь и SHA-256 установленного
релиза. Повторный POST того же ZIP возвращает текущее состояние воркера.
Для файлов, которыми обмениваются активности, задайте постоянный
`TEMPORAL_ARTIFACT_DIR`.

## Секреты и SMTP-аккаунты

На шаге Mail задайте `account: billing-smtp` или укажите аккаунт в
параметрах SMTP-подключения. Worker читает `billing-smtp.json` из
`WORKER_SECRETS_DIR`. Файл содержит объект с полями `username` и
`password`. Для другой операции в том же сценарии можно выбрать другое
имя аккаунта. `from`, `to`, тема, текст и вложения относятся к самому
письму и задаются во входных параметрах. При ошибке SMTP сохраняется EML.

Для существующих ссылок вида `*-env` и `headers-env` worker читает
переменную окружения или одноимённый файл в `WORKER_SECRETS_DIR`.
Например, для загрузки файлов из примера policy задайте
`POLICY_FILE_STORAGE_API_KEY` со значением ключа стенда. Используйте новый
ZIP из проверенной версии, чтобы сохранить ссылки на секреты в релизе.

## Удалённый каталог PF4J

Из корня проекта соберите каталог поставки.

```bash
./gradlew stageActivityCatalog :worker:bootJar
```

Задача складывает индекс и JAR в `build/activity-catalog`. Каждый JAR
доступен по пути `plugins/{id}/{version}/{sha256}.jar`. Индекс
`index.json` содержит версии и SHA-256. Для локальной проверки можно
запустить каталог на loopback.

```bash
docker run --rm -p 127.0.0.1:8991:8080 \
  -v "$PWD/build/activity-catalog:/srv/activity-catalog:ro" \
  -v "$PWD/examples/activity-catalog/nginx.conf:/etc/nginx/conf.d/default.conf:ro" \
  nginx:stable-alpine
```

Передайте worker адрес каталога и доверенную копию индекса.

```bash
WORKER_ACTIVITY_CATALOG_URL=http://127.0.0.1:8991 \
WORKER_ACTIVITY_CATALOG_LOCK="$PWD/build/activity-catalog/index.json" \
java -jar worker/build/libs/worker-service-0.1.0.jar
```

В IntelliJ задайте те же две переменные в Environment variables
конфигурации WorkerApplication. При загрузке ZIP worker узнаёт ID плагина
из каталога операций сценария и проверяет версию и SHA-256 пакета по
локальному доверенному файлу фиксации. Затем скачивает JAR и сверяет
SHA-256 до запуска PF4J. Сохраняйте доступ к прежним фиксациям и JAR,
пока такие релизы ещё восстанавливаются или исполняются.
`WORKER_ACTIVITY_LIBRARY` можно оставить для локальных ресурсов и
подключений. Когда указан HTTP-каталог, JAR берутся из него.

Для удалённых адресов worker требует HTTPS. Публикуйте файлы read-only
и распространяйте файл фиксации вместе с конфигурацией worker по
доверенному каналу. Сам скачанный индекс не следует автоматически
использовать как источник доверия.

## Совместимость с Python

`examples/policy/verify.py` сравнивает скомпилированный вход из трёх
policy YAML и проверяет исполнение на Java, Python, в смешанном режиме
и с HTTP-заглушками исходных сервисов. Общий профиль для этих сценариев
покрывает последовательные и параллельные шаги, условия, сигнал, таймер,
subflow и переход из ветки через `goto` / `return_to`. Отдельные узлы
`type: goto` и `type: iterator` поддерживает Java runtime. Перед переносом
нового сценария на Python проверьте, что он использует общий профиль.
Для миграции работающих процессов оставляйте их исходному runtime и
направляйте новые запуски на очередь проверенного Java-релиза.
