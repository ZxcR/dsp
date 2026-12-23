-- Учёт одного платёжного события (burl). Дедупликация и списание атомарны,
-- поэтому повторное чтение Kafka и дубли биржи безопасны.
--
-- KEYS  1 camp   2 open   3 bal   (см. sync_lease.lua; день берётся из токена ставки)
--       4 seen   STRING  {a:ADV}:seen:BID_ID
-- ARGV  1 секунда ставки   2 цена ставки   3 цена списания   4 срок хранения ключа seen, с
-- Ответ 1 = учтено, 2 = учтено, но опоздало (возможен перерасход), 0 = дубль, -1 = кампания неизвестна
local camp, open, bal, seen = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
if redis.call('EXISTS', camp) == 0 then return -1 end
if not redis.call('SET', seen, '1', 'NX', 'EX', ARGV[4]) then return 0 end

local sec, price, clear = tonumber(ARGV[1]), tonumber(ARGV[2]), tonumber(ARGV[3])
local result = 1
if sec > tonumber(redis.call('HGET', camp, 'released_to') or '0') then
  -- Корзина может стать отрицательной: событие пришло раньше отчёта бидера. Тогда та же сумма
  -- ещё числится в leased, и сумма open + leased остаётся точной.
  redis.call('HINCRBY', open, ARGV[1], -price)
  redis.call('HINCRBY', camp, 'open', -price)
  redis.call('HINCRBY', bal, 'open', -price)
else
  redis.call('HINCRBY', camp, 'late', clear)
  result = 2
end
redis.call('HINCRBY', camp, 'spent', clear)
redis.call('HINCRBY', bal, 'spent', clear)
return result
