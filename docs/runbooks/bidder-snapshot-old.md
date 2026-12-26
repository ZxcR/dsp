# Тревога BidderSnapshotOld: бидер не получает отметок `control`

`bidder_snapshot_age_seconds > 120`. Это возраст самой старой из последних отметок `control` по партициям `campaign.updates`, а без отметок время
от запуска бидера (решение 020). При `snapshot.max_age_s` (300 с) бидер перестаёт ставить: так и задумано, паузы до него не доходят.

## Что проверить

1. `make health`: живы ли `control`, `kafka`, `postgres`.
2. `make logs SVC=control`: есть ли «this instance leads» и ошибки публикатора («cannot write to Kafka», «the lock or the database is lost»).
3. На панели «Сервисы»: `control_publisher_leader` равен 1 хотя бы у одного экземпляра, растёт ли возраст неотправленных записей
   (тогда ещё [control-outbox-stuck.md](control-outbox-stuck.md): пока есть старая неотправленная запись, отметки не идут).
4. `make logs SVC=bidder`: читается ли топик («campaign updates read to the end», ошибки читателя, `kafka_reader_up`).
5. На панели «Бидер», «Отставание чтения campaign.updates: секунды» (`kafka_consumer_lag_seconds{topic="campaign.updates"}`). Около нуля
   при старых отметках: бидер всё прочитал, не пишет `control`. Секунды растут: бидер не успевает или не может читать. Рост бывает на всех
   партициях и на части, и по числу партиций причину не определить: при зависшей обработке растут только те, где есть непрочитанные записи,
   пустые показывают 0. Различать по метрикам читателя:
   - `kafka_reader_up{topic="campaign.updates"}` равен 0 и растёт `kafka_reader_errors_total`: Kafka или лидер партиции не отвечает (причина
     в `make logs SVC=kafka`);
   - `kafka_reader_up` равен 1 и ошибки не растут: Kafka отвечает, а обработка в бидере зависла или не успевает.

   Число сообщений берётся из последнего ответа Kafka, поэтому при молчании и зависании судить по секундам.
6. Рядов отставания нет, хотя бидер отвечает (`up{service="bidder"}` равен 1): читатель не работает. `kafka_reader_up` равен 0: чтение
   оборвалось (топик сбрасывали или обработка вернула ошибку), бидер не ставит и ждёт новый снимок; в `make logs SVC=bidder` есть «campaign
   updates cannot be read on, waiting for a new snapshot», затем «waiting for a snapshot written after the reset of the topic». Нет и
   `kafka_reader_up`: читатель ещё не запускался, бидер не загрузил снимок («snapshot cannot be loaded», «snapshot pointer cannot be read»)
   или снимка ещё нет.

## Что сделать

- Остановлен сервис или хранилище: запустить (`make up`). `control` сам продолжит, бидер вернётся к ставкам без перезапуска.
- `control` работает, но не публикует и не пишет в лог ошибок: перезапустить его (`deploy/compose/dc.sh restart --no-deps control`).
- Бидер не читает топик при исправных `control` и Kafka: перезапустить его (`deploy/compose/dc.sh restart --no-deps bidder`).
- **Рядов отставания нет и `kafka_reader_up` равен 0, топик не сбрасывали**: найти в логе бидера ошибку перед «waiting for a new
  snapshot». Новый снимок от `control` (следующий пункт) запустит читателя заново; если ошибка повторяется, это ошибка в бидере или в данных
  топика.
- **Сбрасывали топик `campaign.updates`** (или том Kafka): бидер ждёт снимок новее всех прежних (решение 020, 10 и 11). Перезапустить `control`
  (`deploy/compose/dc.sh restart --no-deps control`): он сразу пишет новый снимок. Без перезапуска ждать до `snapshot.full_interval_s` (600 с).

`dc.sh restart` перезапускает тот же контейнер без сборки. `make deploy SVC=...` это не перезапуск: он собирает текущее дерево, и если оно
изменено, выкатится изменённое.

## Как убедиться, что прошло

`bidder_snapshot_age_seconds` снова около секунды (панель «Бидер», «Отметки control: возраст»), растёт `bidder_bids_total`, доля отказов
`stale_snapshot` вернулась к нулю.
