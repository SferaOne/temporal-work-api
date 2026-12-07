# Сценарий создания полиса

[Создание](create-policy.yaml) читает черновик и запускает [оплату](payment-policy.yaml)
в отдельной Task Queue. Оплата ждёт `payment_received` до `360h`. При `received`
родитель сохраняет полис и запускает [печать](print-policy.yaml) в третьей очереди.
В дочернем результате доступны данные оплаты или печати. Идентификаторы дочерних
исполнений записываются в `data.payment_workflow_id` и `data.print_workflow_id`.
Ветка ошибки печати вызывает Activity `SendErrorEmailNotification`, объявленную
в исходном Python-сценарии.

## Локальная проверка

Нужны JDK 21, Python с `temporalio` и `PyYAML`, а также Temporal. Для нового локального
Temporal запустите `temporal server start-dev` в отдельном терминале. Из корня проекта
выполните команды, подставив путь к Python-проекту.

```bash
./gradlew build
python3 examples/policy/verify.py --python-project /path/to/temporal/app
```

Скрипт поднимает HTTP-заглушки, создаёт временные релизы и сам запускает воркеры.
Он сравнивает входы двух компиляторов и проверяет три Java-воркера, три
Python-воркера и смешанную схему Java Parent → Python Payment Child → Java Print
Child. В смешанной схеме Activity `GetDraft` также выполняет Python-воркер на
отдельной очереди. Профиль services проверяет HTTP-контракты и файлы полностью
Java-реализации. Для проверки таймера подменяется его длительность на 1 секунду
в одном запускаемом `WorkflowInput`. В YAML остаётся `360h`. Файловые и почтовые
сервисы представлены заглушками. Сумма, ссылки на обязательство и связи полиса
проверяются на входе заглушек.

Для ручного запуска соберите три релиза и запустите заглушку.

```bash
python3 examples/policy/package_release.py
python3 examples/policy/fixture_service.py
```

В отдельных терминалах запустите Worker для каждого релиза. Для Python используется
тот же YAML релиза и команда `python -m shared.libs.mitemporalapp.miportableworker
/path/to/release.yaml` из корня Python-проекта.

```bash
java -jar worker/build/libs/worker-0.1.0.jar worker build/policy-release/create.yaml
java -jar worker/build/libs/worker-0.1.0.jar worker build/policy-release/payment.yaml
java -jar worker/build/libs/worker-0.1.0.jar worker build/policy-release/print.yaml
```

Укажем родителю ID `policy-local`. Команда `progress` позволяет проверить, что дочерний
workflow дошёл до `await_payment_status`.

```bash
printf '%s\n' '{"draft_id":"draft /1","policy_id":"policy-1"}' >/tmp/policy-context.json
printf '%s\n' '{"id":"payment-success","payload":{"obligationId":"obligation-1"}}' >/tmp/policy-signal.json
java -jar worker/build/libs/worker-0.1.0.jar start build/policy-release/create.yaml policy-local /tmp/policy-context.json
java -jar worker/build/libs/worker-0.1.0.jar progress build/policy-release/payment.yaml policy-local_subflow_payment_policy_workflow
java -jar worker/build/libs/worker-0.1.0.jar signal build/policy-release/payment.yaml policy-local_subflow_payment_policy_workflow payment_received /tmp/policy-signal.json
java -jar worker/build/libs/worker-0.1.0.jar result build/policy-release/create.yaml policy-local
```

## Конфигурация Activity

В `activities.<имя>.config` хранятся параметры операции по умолчанию. `config` на
шаге или на элементе `parallel.activities` заменяет одноимённые поля целиком.
Отсутствующий ключ сохраняет значение из объявления. Сценарий переопределяет
параметры записи `catalog`. При наличии `config` в объявлении или на шаге вызов
выглядит как `Activity(ctx, config)`. В остальных случаях используется `Activity(ctx)`.

```yaml
activities:
  LookupPolicy:
    timeout: 20
    retries: 3
    config:
      method: GET
      url: /api/policies/{policy_id}
      path-params:
        policy_id: ctx.policy_id
      headers:
        Accept: application/json
      params:
        include: [holder, premium]
  CreatePolicy:
    config:
      method: POST
      url: /api/policies/resolved
      data:
        policyId: ctx.data.resolved_policy.policyId
        __relations: ctx.data.resolved_policy.relations
```

`url` начинается с `/`. Имя подключения выбирается в `catalog`, а `base-url`
и ссылка на секрет задаются в `connections` релиза. Значения `ctx.*` подставляет
провайдер внутри Activity, сохраняя тип JSON. `params` кодирует query string, массивы
повторяют ключ, а `null` пропускает параметр. `data` передаётся как JSON-тело.
`headers`, `params` и `data` опциональны. `result-key` в каталоге задаёт оболочку
ответа для существующих Activity-контрактов. Для Python-провайдера проверка по
`request-schema` и `response-schema` использует пакет `jsonschema`.

Редактор может строить форму по [схеме HTTP config](http-config.schema.json).
Она принимает частичную конфигурацию для шага. После применения значений по
умолчанию HTTP-провайдеру нужен `url`. Параметры соединения и секреты остаются
в релизе. Аргументы Activity попадают в историю Temporal.

## Все Activity в Java

Для запуска с существующими сервисами используй профиль [Java Activities](JAVA_SERVICES.md).
Он привязывает все 24 Activity к HTTP, JSON-ремаперу и Mail, собранным как PF4J-плагины.

## Переход на Java с текущими Python Activity

Подготовьте YAML со следующими подключениями и адресами вашего окружения.
При наличии авторизации задайте `bearer-token-env` в соответствующем подключении.

```yaml
draft: {base-url: "http://draft-service:8080"}
policy-writer: {base-url: "http://policy-writer:8080"}
obligation: {base-url: "http://obligation-service:8080"}
payment-gateway: {base-url: "http://payment-gateway:8080"}
payment-intake: {base-url: "http://payment-intake:8080"}
```

```bash
python3 examples/policy/package_release.py --legacy-connections /path/to/connections.yaml \
  --output build/policy-migration --queue-prefix policy-java
```

Разверните три Java-воркера с новыми Workflow Task Queue из релизов.
Шесть HTTP-операций выполнятся через PF4J. `activity-queue-overrides` направит
остальные операции в `create-policy-queue`, `payment-policy-queue` и
`print-policy-queue`, где их обрабатывают существующие Python-воркеры.
Новые исполнения запускаются с новыми Task Queue, прежние получают задачи
от своих воркеров до завершения. Соединения и маршрутизация проверяются при сборке релиза. Сквозные проверки
используют локальные HTTP-заглушки.

## Что сохраняет визуальный редактор

| Элемент | Поля YAML |
|---|---|
| Узел Activity | `name`, `activity`, `config`, `output` |
| Параллельная группа | `type: parallel`, `activities` |
| Развилка | `condition`, `source` или `expressions`, `branches[].case` и `default` |
| Ожидание | `type: wait`, `signals`, `timeout`, `output` |
| Подпроцесс | `type: subflow`, `workflow`, `input`, `timeout`, `output` и `on_error` |
| Обратный переход | `goto` или `return_to` внутри ветки |

Сохраняйте стабильные имена шагов и подпроцессов. Ссылка `goto` указывает на
верхнеуровневый шаг, где также объявляются `wait`. `subflow` ждёт результат
дочернего workflow. `wait` сохраняет `source` и `payload` в `wait_results`.
Выход поддерживает строку, список полей и отображение
`{поле_контекста: путь.в.результате}`. Например, `{payment_source: source}`
переименовывает поле при экспорте результата ожидания. Для каждого вызова
`subflow` требуется запись в `workflows` с YAML и Task Queue.

В условиях работают `on_boolean`, `on_named`, `on_bits`, `on_choice`,
`on_wait_result` и `on_failure`. `on_named.expressions` содержит
выражения или имена из `conditions`. `bits` можно использовать как подписи битов
в редакторе. При отсутствии совпадения выбирается `default` или
`case: __default__`. `on_failure` читает ошибку, записанную в контекст. Например,
параллельная группа записывает ошибку после завершения всех Activity.
Последовательная Activity с исчерпанными retry завершает Workflow с ошибкой SDK.

Разметку холста и визуальные координаты можно сохранять отдельно от исполняемого YAML.
Связи с Activity хранят логические имена. При публикации отдельный релиз сопоставляет
их с версиями каталога, подключениями и Task Queue. [Проверка расширения DSL](dsl-probe.yaml)
показывает булевый `case`, ветвление по списку масок и срок исполнения Child с
`on_error`.
