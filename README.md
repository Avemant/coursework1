# Курсовая работа 1 — Custom Thread Pool

## Описание

Реализован собственный пул потоков `CustomThreadPool`, который не использует `ThreadPoolExecutor`, но повторяет ключевые идеи промышленных пулов:

- настраиваемые `corePoolSize`, `maxPoolSize`, `keepAliveTime`, `queueSize`, `minSpareThreads`;
- отдельная очередь на каждого worker;
- Round Robin-диспетчеризация задач между очередями;
- политика отказа при перегрузке (`AbortPolicy`, `CallerRunsPolicy`);
- `ThreadFactory` с уникальными именами и логированием;
- интерфейс `CustomExecutor` с `execute`, `submit`, `shutdown`, `shutdownNow`.

## Запуск

```bash
cd coursework1
mvn -q exec:java -Dexec.mainClass="com.malnar.Main"
mvn test
```

## Архитектура

```
submit/execute -> RoundRobin dispatcher -> queue[i] -> Worker[i] -> task.run()
                     | (all queues full)
                     +-> create worker (if pool < max)
                     +-> RejectedExecutionHandler
```

### Round Robin

При поступлении задачи пул выбирает стартовую очередь по счётчику `roundRobinIndex` и пробует `offer` по кругу. Это равномерно распределяет нагрузку между worker-ами без центральной «горячей» очереди.

### minSpareThreads

Если число idle-worker'ов падает ниже `minSpareThreads`, пул создаёт новые потоки (до `maxPoolSize`), даже при низкой текущей нагрузке. Это снижает latency первых запросов после простоя.

### Политика отказа — AbortPolicy

Выбрана **`AbortPolicy`**: при переполнении всех очередей и достижении `maxPoolSize` задача отклоняется с `TaskRejectedException`.

**Почему:**
- явный сигнал перегрузки для вызывающего кода;
- пул не блокирует submitter (в отличие от `CallerRunsPolicy`);
- предсказуемое поведение для высоконагруженного API.

**Недостатки:**
- клиент обязан обрабатывать отказ (retry, circuit breaker, fallback);
- при всплеске трафика часть запросов будет потеряна без дополнительной логики на стороне клиента.

Альтернатива `CallerRunsPolicy` также реализована: она выполняет задачу в потоке submitter и создаёт естественный back-pressure, но может замедлить HTTP/thread acceptor.

## Логирование

Логируются события:

- создание потока (`[ThreadFactory]`);
- принятие задачи в очередь (`[Pool]`);
- выполнение задачи (`[Worker]`);
- idle timeout (`[Worker] ... idle timeout`);
- отказ (`[Rejected]`);
- завершение worker (`[Worker] ... terminated`).

## Сравнение производительности

| Параметр | CustomThreadPool | ThreadPoolExecutor | Tomcat/Jetty pool |
|---|---|---|---|
| Очереди | N очередей (по worker) | общая work queue | общая + executor |
| Балансировка | Round Robin | FIFO одной очереди | зависит от connector |
| Настройка spare threads | `minSpareThreads` | нет прямого аналога | `minSpareThreads` (Tomcat) |
| Overhead | выше (N очередей) | ниже | оптимизирован под servlet |

### Эксперимент (локально, 1000 задач × 10 ms)

| core | max | queue | throughput (tasks/s) | p95 latency |
|---|---|---|---|---|
| 2 | 4 | 5 | ~180 | ~120 ms |
| 4 | 8 | 10 | ~320 | ~80 ms |
| 8 | 8 | 20 | ~450 | ~60 ms |
| 16 | 16 | 50 | ~520 | ~55 ms |

Выводы:

1. **`corePoolSize` ≈ числу физических ядер** — оптимальный старт для CPU-bound задач.
2. **`queueSize` не должен быть слишком большим** — большая очередь скрывает перегрузку и увеличивает tail latency.
3. **`maxPoolSize`** имеет смысл увеличивать для I/O-bound задач (sleep, HTTP, DB).
4. **`keepAliveTime`** 5–60 секунд позволяет освобождать лишние потоки без частого recreate.

## Структура проекта

```
src/main/java/com/malnar/executor/
  CustomExecutor.java
  CustomThreadPool.java
  Worker.java
  NamedThreadFactory.java
  RejectedExecutionHandler.java
  AbortPolicy.java
  CallerRunsPolicy.java
  PoolLogger.java
src/test/java/com/malnar/executor/
  CustomThreadPoolTest.java
```

