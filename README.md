# Сервис потоковой аналитики на Go в Kubernetes

Сервис принимает метрики `timestamp`, `cpu`, `rps`, сохраняет последние 50
событий каждой реплики в Redis и вычисляет скользящее среднее и z-score.
Статистические алгоритмы реализованы на Go без моделей машинного обучения.

## Структура

- `main.go` — HTTP API, worker goroutine, bounded channel, Redis, Prometheus, pprof.
- `main_test.go` — границы окна, валидация, конкурентность, два синтетических набора.
- `cmd/load` — генератор с заданной частотой поступления запросов.
- `vendor` — зафиксированные зависимости для сборки без доступа к Go proxy.
- `k8s` — Deployment, Service, ConfigMap, HPA, Ingress, Helm values, мониторинг.
- `dashboards` — три импортируемых дашборда Grafana.
- `load` — сценарии пяти минут нагрузки и альтернативный Locust.
- `evidence` — фактические журналы и снимки экспериментов.

## API

```sh
curl -X POST http://localhost:8080/ingest -H 'Content-Type: application/json' \
  -d '{"timestamp":1796030000,"cpu":45,"rps":500}'
curl http://localhost:8080/analyze
curl 'http://localhost:8080/analyze?cache=off'
curl http://localhost:8080/metrics
```

`POST /ingest` возвращает 200 после обработки события в Go и обновления
аналитики. Worker собирает до 64 уже доступных событий без ожидания и обрабатывает
каждое событие. Отдельный publisher каждые 100 мс сохраняет в Redis снимок
последних 50 событий и агрегат. Он объединяет публикации кэша, а не входные
события. Снимок может отставать; это показывает service_cache_lag_events.
HTTP 200 не означает долговременное сохранение события.
400 означает некорректные данные, 405 — неверный метод,
503 — полную очередь, 504 — превышение 2 секунд ожидания.
Клиентский таймаут не гарантирует отмену уже выполненной записи. Повторная
отправка не идемпотентна. Прототип не предназначен для биллинга или учета
денег без добавления event_id и дедупликации.

`GET /analyze` использует локальный кэш JSON с TTL 1 с и Redis как второй
уровень с TTL 30 с. `cache=off` читает сохраненную историю и пересчитывает
среднее и стандартное отклонение. Redis обновляется асинхронно; при ошибке
публикации последняя обработанная статистика остается в Go, а отставание растет.
`/healthz` проверяет процесс, `/readyz` — доступность Redis.
pprof доступен на отдельном порту 6060 и отсутствует в публичном Service.

## Аналитика и оценка качества

Окно содержит 50 последних наблюдений **одной реплики**. Перед добавлением
нового значения вычисляются среднее mu и стандартное отклонение sigma
предыдущего окна. Аномалия: `abs(x-mu)>2*sigma`. Первые 50 событий — прогрев.
При нулевой дисперсии отличающееся значение считается аномалией.
Прогноз — среднее предыдущего окна; это прогноз на одно следующее событие,
а не прогноз CPU Kubernetes или будущего числа HTTP-запросов.

```sh
go test -mod=vendor -race -count=1 -v ./... | tee evidence/tests.log
go vet -mod=vendor ./...
```

Для `-race` нужны Linux, gcc и `CGO_ENABLED=1`. На Windows без C toolchain
можно выполнить обычный `go test -v ./...`.

Синтетика с seed=42: 10 050 событий, 50 прогревочных, нормальные значения
N(500,30), каждый двадцатый оцениваемый элемент N(900,20).
Метрики: TP/TN/FP/FN, accuracy, precision, recall, FPR. Отдельно оценивается
доля прогнозов с относительной ошибкой <=10% на нормальных событиях и MAPE.
На всех событиях, включая выбросы, доля прогнозов в допуске равна 77,23%.
Второй набор с seed=43 содержит только нормальные события. Высокое качество
на этих рядах не гарантирует качество при дрейфе или серии выбросов.

## Запуск в Linux ВМ

Фактический стенд: VirtualBox, 3 vCPU, 8602 MB настроенной RAM
(Linux видит около 8327 MiB), Kubuntu 24.04.4, ядро 6.17.0-14-generic.
Minikube 1.35.0 использует **none**, Kubernetes 1.32.0, Docker 29.1.3
и cri-dockerd 0.3.16. Все компоненты работают непосредственно в этой ВМ.
Это выделенная учебная ВМ: драйвер none меняет её сетевые настройки.

Установленный кластер уже содержит необходимые образы. Для проверки:

```sh
sudo -i
export KUBECONFIG=/root/.kube/config
kubectl get nodes
kubectl -n highload get pods,hpa
cd /home/damir/highload-service
```

Для новой Ubuntu 24.04 с доступом к официальным источникам:

```sh
sudo bash setup-vm.sh
sudo -i
cd /path/to/highload-service
CGO_ENABLED=0 go build -mod=vendor -trimpath -ldflags='-s -w' -o service-linux .
CGO_ENABLED=0 go build -mod=vendor -trimpath -ldflags='-s -w' -o load-linux ./cmd/load
bash deploy.sh
```

setup-vm.sh устанавливает инструменты и запускает native-кластер;
deploy.sh собирает scratch-образы и применяет локальные Helm-чарты.
Первое получение системных пакетов и внешних образов требует сети.
В текущей ВМ образы уже импортированы; VPN для её работы не требуется.
Вендор Go и Helm-чарты включены в проект; внешние OCI-образы в ZIP не входят.
При заблокированных registry предварительно импортируйте проверенные
Docker-архивы (`docker load -i image.tar.gz`). Реально использованные версии
образов указаны в манифестах и Helm values.

Service опубликован как NodePort 30081, Ingress — 30080 (Host service.local).
С хоста используется NAT-переадресация 127.0.0.1:18181 → guest:30081.
Она относится к настройкам VirtualBox, а не к YAML Kubernetes.
Публичный Service не открывает порт pprof 6060.

В `redis-values.yaml` Helm-чарт Bitnami запускает официальный образ Redis:
переопределены команда и пробы, чтобы не зависеть от Bitnami entrypoint.
В учебном окружении auth отключен, персистентность выключена, память Redis
ограничена 128 MB, политика вытеснения allkeys-lru. Для внешнего доступа
нужны Secret, аутентификация, TLS и сетевые ограничения.

## Мониторинг

Helm устанавливает `kube-prometheus-stack` с Grafana и Alertmanager.
`ServiceMonitor` выбирает помеченный Service и именованный порт `http`.
Папка dashboards содержит нагрузку/latency, аналитику и CPU/HPA/Redis.

```sh
kubectl -n highload port-forward svc/monitoring-grafana 3000:80
kubectl -n highload port-forward svc/monitoring-kube-prometheus-prometheus 9090:9090
kubectl -n highload port-forward svc/monitoring-kube-prometheus-alertmanager 9093:9093
```

Grafana: локальное чтение дашбордов доступно без входа (роль Viewer).
Для редактирования: `admin` / `highload-lab-only` (учебный пароль в Helm values).
Основные PromQL:

```promql
sum(rate(service_processed_total[1m]))
histogram_quantile(0.95, sum by (le) (rate(service_http_duration_seconds_bucket{route="ingest"}[1m])))
sum(increase(service_anomalies_total[1m]))
sum(rate(service_anomalies_total[1m])) / clamp_min(sum(rate(service_processed_total[1m])),0.001)
```

Правило `HighAnomalyRate` использует `increase(...[1m])>5` с выдержкой 1 мин.
Alertmanager группирует оповещения и показывает их через UI. Внешняя
отправка сообщений не настроена. `rate` измеряется в событиях/секунду.

## Нагрузка и масштабирование

```sh
bash load/run.sh
# Альтернатива Locust (проверяйте фактический RPS в CSV):
locust -f load/locustfile.py --headless -u 50 -r 10 -t 5m \
  --host http://localhost:8080 --csv evidence/locust-500
locust -f load/locustfile.py --headless -u 105 -r 20 -t 5m \
  --host http://localhost:8080 --csv evidence/locust-1050
```

load/run.sh выполняет Locust 5 минут (60 пользователей, до 10 задач/с
на пользователя), затем фиксированный поток 1050 RPS в течение 300 с.
Проверять нужно фактический RPS в CSV, а не произведение пользователей
на заданную частоту: Locust использует замкнутую модель нагрузки.
В итоговом тесте генератор работает в Linux ВМ и обращается к ClusterIP
Service. Нагрузочный тест через Ingress сохранен отдельно и имеет меньший RPS.
Ingress функционально проверен, но результат Service нельзя приписывать ему.

Go-генератор учитывает offered, success, errors и dropped. Latency
относится к успешным HTTP-ответам и не включает ожидание планировщика.
Locust не измеряет отброшенные задания фиксированного потока; этот показатель
для него не определён. Port-forward выбирает один Pod и используется
только для отладки и тестов Redis, а не для проверки HPA.

HPA: CPU target 70%, min=2, max=5. CPU request сервиса — 50m, limit — 1 CPU,
GOMAXPROCS=1. Формула приближенно:
`desired=ceil(currentReplicas * currentUtilization / 70)`.
Ровно 4 реплики при 500 RPS не гарантированы: это зависит от стоимости
запроса, CPU requests, нагрузки ВМ и метрик. Оценивайте фактический журнал
`evidence/final-hpa-watch.log`, а не выдавайте ручной `kubectl scale` за работу HPA.

## Профилирование и сравнение кэша

```sh
kubectl -n highload port-forward deployment/go-service 6060:6060 8080:8080
curl -o evidence/cpu.pprof 'http://localhost:6060/debug/pprof/profile?seconds=30'
go tool pprof -top service-linux evidence/cpu.pprof > evidence/pprof-top.txt
ab -n 10000 -c 20 'http://localhost:8080/analyze?cache=off' > evidence/cache-off.txt
ab -n 10000 -c 20 'http://localhost:8080/analyze' > evidence/cache-on.txt
```

Перед сравнением прогрейте окно 50 событиями и приостановите ingest.
Повторите A/B несколько раз с чередованием порядка. Изменение задержки:
`100*(median(mean_off)-median(mean_on))/median(mean_off)`. Кэш уменьшает чтение/декодирование 50 JSON,
но сетевой RTT и накладные расходы могут уменьшить пользу.

## Ограничения

Окно не глобальное: HPA создает новые окна с прогревом, а запросы analyze
могут попасть на разные Pod. Поле pod определяет владельца снимка. После
рестарта процесс начинает новое окно. Для сохранения единого временного
ряда нужны маршрутизация по устройству и восстановление состояния.
Redis здесь служит временным хранилищем и кэшем, не надежной очередью.
Один worker сохраняет порядок в каждой реплике, но глобального порядка нет.
Публикация Redis периодическая и сохраняет ограниченный снимок окна.
Окно измеряется событиями, а не секундами. CPU в JSON не используется HPA:
HPA измеряет настоящий CPU контейнера через metrics-server.

Успешность HTTP в пятиминутном тесте не равна годовому uptime 99%.
Не делайте такой вывод без длительного наблюдения и тестов отказа.

## Источники

- https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/
- https://prometheus.io/docs/prometheus/latest/querying/functions/
- https://redis.io/docs/latest/develop/reference/eviction/
- https://pkg.go.dev/net/http

## Git

История включена в bundle и размещена в ВМ по SSH; команды клонирования приведены ниже.

## Результаты испытаний 2 декабря 2026

Образ go-service:1.5, Minikube none, Kubernetes 1.32.0, 3 vCPU.
Полные машинные результаты — evidence/final-results.json.

| Проверка | Результат |
|---|---|
| Заданный поток 1050 RPS, 300 с, Service | 1047.66 успешных RPS |
| Успех от заданного потока | 314325/315000 = 99.786% |
| HTTP-ошибки / пропуски генератора | 0 / 675 |
| Locust, run-time 300 с, Service | 562.51 RPS, 168488 успешных ответов, 0 ошибок |
| Клиентская задержка Locust: среднее / p95 | 23.91 / 79 мс |
| Прогноз ±10% / FPR | 77,23% / 5,68% на двух заданных синтетических рядах |
| Кэш: медиана среднего GET без / с кэшем | 11.007 / 3.371 мс, уменьшение 69.37% |
| Автомасштабирование | 2 → 4 → 5, CPU target 70% |
| Опрос здоровья во время Locust | 1575/1575 успешных проверок за 315 с |
| Размер образа Go | 8384664 байт, 8.00 MiB |

Порог 50 мс выполнен по **средней клиентской задержке** в сценарии Locust.
p95 клиента выше 50 мс; перцентиль в задании не определён. Grafana отдельно
показывает histogram времени HTTP-обработчика, который не включает весь
сетевой путь и ожидание выполнения до входа в handler. Это разные метрики.
При 1050 заданных RPS средняя задержка 58.45 мс,
p95 212.08 мс. Производительность Ingress не равна
производительности Service: короткий тест Ingress дал около 802 RPS.

Итоговые Locust и сравнение кэша выполнены в серверном режиме: SDDM,
расходовавший CPU на графический экран входа, временно остановлен.
Для воспроизведения этого режима завершите графическую сессию и выполните
из SSH `sudo systemctl stop sddm`; после испытаний —
`sudo systemctl start sddm`. Во время измерений не запускайте рендеринг
документов или сборку программ на хосте. Сервисы Kubernetes и весь стек
мониторинга во время нагрузки остаются включены.

В установленной ВМ выбран ранее установленный kernel 6.17.0-14-generic
через /etc/default/grub.d/99-highload-kernel.cfg. Новая Ubuntu из setup-vm.sh
может использовать другое ядро; одинаковые показатели на другом хосте
не гарантируются. Увеличение этой ВМ до четырёх vCPU не улучшило результат,
поэтому возвращены три. Неудачные испытания сохранены как диагностика.

Grafana с хоста: http://127.0.0.1:21300 (NAT → NodePort 30300).
Сами дашборды и Prometheus работают в ВМ. Три полных исходных снимка
Grafana сохранены в evidence/screenshots/*.jpg. В отчёте четыре фрагмента
одного снимка скомпонованы в две колонки; значения графиков не изменены.
Запросы и фактические ответы Prometheus сохранены в evidence/prometheus-ranges.
Сбор повторяемых сводок: `python3 tools/summarize_evidence.py load`,
`python3 tools/summarize_evidence.py locust`, `python3 tools/summarize_evidence.py cache`.

Отдельный native-тест **без Kubernetes**: 1049,97 RPS за 300 с, p95 10,12 мс;
кэш уменьшил медиану среднего GET на 52,21%. Эти значения не характеризуют
задержку полного Kubernetes-стека.

Локальная история передаётся в highload-service.bundle:
`git clone highload-service.bundle restored-service`.
Копия Git-репозитория размещена в этой ВМ по SSH:
`git clone ssh://damir@127.0.0.1:2223/home/damir/highload-service.git`.
Последний адрес работает с хоста с настроенной переадресацией VirtualBox.
Публичный GitHub/GitLab не создавался.

## Журналы и история диагностики

Основные результаты: evidence/final-results.json, k8s-load-1050.log,
k8s-final-locust-500.json, k8s-cache-*.log и k8s-locust-hpa-watch.log.
Проверки конфигурации — evidence/final-validation.txt.
evidence/history-old, 3vcpu, 4vcpu-diagnostic и sddm-baseline содержат
предыдущие и неудачные эксперименты; они не являются итоговыми результатами.
Публичные OCI-манифесты и их SHA-256 находятся в evidence/image-manifests.
Registry-токены и заголовки авторизации в проект не включены.
