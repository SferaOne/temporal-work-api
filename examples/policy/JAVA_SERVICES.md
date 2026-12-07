# Полис на Java-воркерах с существующими сервисами

Три YAML сценария описывают порядок операций, параллельные группы, ожидание
`payment_received` и ветку печати. Сценарий ссылается на логические имена Activity.
[Каталог](java-catalog.yaml) связывает каждое имя с версией конфигурации и PF4J-провайдером.
[Подключения](service-connections.yaml) задают адреса и способ доставки почты для окружения.

## Что перенесено из Python

| Activity | Поведение | Провайдер и конфигурация |
|---|---|---|
| `GetDraft`, `CreatePolicy` | Чтение черновика и запись полиса со связями | HTTP, настройки запросов в сценарии создания |
| `ExtractPDNDataFromDraft`, `ExtractInsuranceObjectDataFromDraft`, `ExtractPolicyDataFromDraft` | Атрибуты участников и транспорта, данные договора и начальные связи | Ремаперы `draft-parties`, `draft-objects`, `draft-policy` |
| `SendPDNDataToCustomerProfile`, `SendInsuranceObjectDataToInsurObjectStorage` | Один POST на элемент, сопоставление исходного и выданного ID | HTTP с `items`, `item.person` или `item.object` и преобразованием ответа |
| `ResolvePolicyReferences` | Объединение связей, разворачивание ролей, замена `POLICYHOLDER` на `POLICY_HOLDER` | Ремапер `resolve-relations` |
| `SendObligationData`, `GetPaymentLink`, `GetObligation`, `GetPayment` | Создание обязательства и ссылки, чтение данных по ID из сигнала | HTTP, настройки запросов в сценарии оплаты |
| `SetStatus`, `CheckPayment` | Статус таймаута, сверка суммы, обязательства, ссылки и полиса | Ремаперы `timeout-status` и `payment-status` |
| `GetPolicyProjection` | Чтение и декодирование JSON из `document.value`. HTTP 404 допускает retry, пока проекция формируется | HTTP с `response-transform` |
| `GetPartyProjection`, `GetInshuranceObjectProjection` | Чтение участников и объекта по связям проекции | HTTP с `items-transform` для участников и одиночным GET для объекта |
| `ResolvePolicy` | Модель печати, роли, периоды, данные транспорта и тарифы | Ремапер `print-model` |
| `PrintPolicy`, `ConvertToPdf`, `UploadFileActivity` | Рендеринг DOCX из шаблона, конвертация в PDF, загрузка в хранилище | HTTP multipart с ресурсом релиза и ссылками на файлы |
| `SendToEmail`, `SendEmailNotification`, `SendErrorEmailNotification` | Письмо со ссылкой на оплату, письмо с PDF, письмо об ошибке | Mail с отдельными преобразованиями темы, тела и вложений |

Проверяемые контракты форматов описаны в [JSON Schema](java-schemas.yaml).
Ремаперы принимают JSON и возвращают JSON. Библиотека JSLT компилирует их при
загрузке релиза. Вход и выход ремапера проверяются по JSON Schema.
`GetPartyProjection` использует конфигурируемую HTTP-итерацию.
`items-transform` формирует упорядоченный список `{role, targetId}` из
проекции. Вариант `items: ctx.data.party_requests` читает подготовленный
список из контекста. `items-input-schema` проверяет контекст перед JSLT,
`items-schema` проверяет список до первого запроса, а `result-schema`
проверяет собранный массив `{role, person}`.
`response-transform` получает `ctx`, `item` и `response`. Mail принимает
`subject`, `text` и опциональный список `attachments`, сформированные из контекста.

Идентификаторы `policy_id` и `draft_id` задаются входным JSON. Команда `start`
проверяет наличие обоих полей в профиле `policy-services`. Сценарий использует
входной `policy_id` при оплате, записи полиса и печати. `draft_id` используется
для загрузки черновика. Отсутствующие или некорректные данные сверки оплаты
ведут к `rejected`.

При рендеринге и конвертации воркер сохраняет промежуточные файлы в
`artifacts/<run_id>/<id>` относительно релиза. Конвертер, загрузка и письмо
читают файлы оттуда. Workflow хранит метаданные ссылки `id`, `name`,
`content_type` и `size`. Если экземпляры воркера печати запускаются на разных
хостах, задай им `TEMPORAL_ARTIFACT_DIR` с общим хранилищем.

Готовый PDF публикует `UploadFileActivity` через `POST /api/v1/files`.
В результате дочернего workflow `data.uuid` и `data.checksum` приходят из
ответа файлового фасада. `data.pdf_file.id` содержит идентификатор
промежуточного файла.

## Сборка и запуск

Собери JAR и пакет из корня Java-проекта. В `--template` указывается оригинальный
DOCX-шаблон из Python-проекта.

```bash
./gradlew build
python3 examples/policy/package_release.py \
  --service-connections examples/policy/service-connections.yaml \
  --template /path/to/temporal/app/service/template/osago_policy.docx
```

Скрипт `package_release.py` создаёт `build/policy-services/create.yaml`,
`payment.yaml` и `print.yaml`. Gradle собирает JAR, а `./gradlew clean`
удаляет каталог `build` вместе с релизом. После `clean build` снова запусти
`package_release.py`.
Они используют очереди `policy-services-create`, `policy-services-payment` и
`policy-services-print`. Для подключения `file-storage` передайте ключ
стенда через `POLICY_FILE_STORAGE_API_KEY` или одноимённый файл в
`WORKER_SECRETS_DIR`. Для готового PDF используется тестовый bucket
`swagger-test-bucket`. По умолчанию Java подключается к Temporal на
`127.0.0.1:7233` в namespace `default`.

Запусти по одной строке в отдельных терминалах. Этот профиль использует адреса
сервисов из `service-connections.yaml` и регистрирует все Activity в Java.

```bash
java -jar worker/build/libs/worker-0.1.0.jar worker build/policy-services/create.yaml
java -jar worker/build/libs/worker-0.1.0.jar worker build/policy-services/payment.yaml
java -jar worker/build/libs/worker-0.1.0.jar worker build/policy-services/print.yaml
```

Для диагностики запуска добавь `--log-level debug`.

```bash
java -jar worker/build/libs/worker-0.1.0.jar worker build/policy-services/create.yaml --log-level debug
```

На уровне `info` видны загрузка релиза, подключение к Temporal и сообщение
`Worker started`. Уровень `error` оставляет ошибки в stderr.

Для `start` передай оба идентификатора в JSON.
`payment_received` адресуется дочернему исполнению
`<workflow-id>_subflow_payment_policy_workflow`. Его payload содержит ID записи
оплаты в `id` и ID обязательства в `payload.obligationId`. Если сигнал доставляет
отдельный сервис, дождись его обработки перед чтением результата.

```json
{
  "policy_id": "01a162e4-43db-7a21-9cf2-814074b8b52f",
  "draft_id": "01a162e4-43db-7a21-9cf2-814074b8b52f"
}
```

В конфигурации стенда `mail.delivery: file` записывает письма со всеми вложениями
в файлы `.eml`. Для SMTP используй `delivery: smtp`, `host`, `port` и
`security: starttls` или `security: tls`. При сбое SMTP воркер сохраняет
готовое письмо как `.eml` и возвращает `status: SAVED` и `message_file`.
Адреса и учётные данные можно передать
через `from-env`, `to-env`, `username-env` и `password-env`. Перед отправкой
писем выбери тестовые адреса и SMTP-сервис своего окружения.

## Скачать готовый PDF

После успешного выполнения печати возьми UUID из результата родительского
workflow. Эти команды используют файл `result.json`, полученный командой
`result`, и статический заголовок из подключения фасада.

```bash
FILE_UUID="$(jq -er '.results.PrintPolicyWorkflow.data.uuid' result.json)" &&
curl -fsS "http://localhost:8190/api/v1/files/$FILE_UUID/download" \
  -H "X-API-Key: dev-key-change-in-production" -o policy.pdf
```

Метаданные и контрольная сумма доступны через `GET /api/v1/files/{uuid}`.
Маршруты описаны в [Swagger фасада](http://localhost:8190/swagger/index.html).

## REST для сигналов и статуса

Pusher и Pooler запускаются отдельными приложениями. Для них нужны адрес и
namespace Temporal. Они берутся из `TEMPORAL_ADDRESS` и `TEMPORAL_NAMESPACE`.
Воркеры сценариев запускаются отдельно, как описано выше.

```bash
java -jar ../temporal-process-api/pusher/build/libs/pusher-0.1.0.jar
java -jar ../temporal-process-api/pooler/build/libs/pooler-0.1.0.jar
```

Через Java Pusher отправь сигнал на `5655`. Файл `payment.json` содержит запись
из payment-intake.

```bash
PUSH_BASE_URL=http://127.0.0.1:5655 bash examples/policy/push-payment.sh "$PAYMENT_WORKFLOW_ID" "$RUN_DIR/payment.json"
```

Без аргументов скрипт использует ID и payload примера и обращается к Python API
на `5654`. Для другого исполнения передай оба аргумента.

Pooler на `5656` принимает запросы `GET /proc/{workflow_id}/progress`,
`/status` и `/result?wait=30`. Для прогресса оплаты используй ID дочернего
исполнения, а для итогового результата полиса — ID родителя.

## Проверка

```bash
python3 examples/policy/verify.py --python-project /path/to/temporal/app --profile services
```

Проверка поднимает отдельный HTTP-сервис с контрактами внешних сервисов и использует
доступный Temporal. Она проверяет JSON-запросы и связи полиса, ожидание сигнала,
неуспешную оплату, таймаут, DOCX и PDF через multipart, содержимое вложения и письмо
после ошибки загрузки. Gradle также проверяет отправку на локальный SMTP-сервер.
