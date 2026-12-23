-- Синхронизация доли бюджета одной кампании с одним бидером.
-- Инвариант: spent + open + leased <= limit (кампания за день и баланс клиента).
-- Все суммы целые, в микроединицах валюты. Все ключи одного клиента лежат в одном слоте: {a:<adv>}.
--
-- KEYS  1 camp   HASH  {a:ADV}:c:CID:DAY        limit spent open leased released_to status pace late over
--       2 open   HASH  {a:ADV}:c:CID:DAY:open   секунда ставки -> сумма открытых ставок
--       3 lease  HASH  {a:ADV}:c:CID:DAY:lease  бидер -> "остаток:истекает_мс:seq", остаток -1 = доля закрыта
--       4 bal    HASH  {a:ADV}:bal              limit spent open leased
-- ARGV  1 now_ms (0 = взять время Redis)   2 release_to: водяной знак потока минус окно, в секундах
--       3 lease_ms   4 bidder   5 seq   6 want   7 min_grant   8 final (0/1)   9 n   далее n пар: секунда, сумма
-- Ответ {остаток доли, ttl_мс, свободно после выдачи, spent, pace_ppm}; остаток -1 = кампания неизвестна
local camp, open, lease, bal = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local now = tonumber(ARGV[1])
if now == 0 then
  local t = redis.call('TIME')
  now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
local rel, lease_ms = tonumber(ARGV[2]), tonumber(ARGV[3])
local bidder, seq = ARGV[4], tonumber(ARGV[5])
local want, min_grant, final, n = tonumber(ARGV[6]), tonumber(ARGV[7]), ARGV[8] == '1', tonumber(ARGV[9])

if redis.call('EXISTS', camp) == 0 then return { -1, 0, 0, 0, 0 } end

local function num(h, f) return tonumber(redis.call('HGET', h, f) or '0') end
local function add(f, d)
  if d ~= 0 then
    redis.call('HINCRBY', camp, f, d)
    redis.call('HINCRBY', bal, f, d)
  end
end

-- 1. Истёкшие доли. Бидер мог сделать ставки и не успеть отчитаться, поэтому весь остаток
--    переходит в открытые ставки и вернётся в бюджет через окно, если списаний не будет.
local rem, exp, last, state = 0, 0, 0, 'none'
local all = redis.call('HGETALL', lease)
for i = 1, #all, 2 do
  local b = all[i]
  local r, e, s = string.match(all[i + 1], '^(%-?%d+):(%d+):(%d+)$')
  r, e, s = tonumber(r), tonumber(e), tonumber(s)
  if r >= 0 and e <= now then
    if r > 0 then
      redis.call('HINCRBY', open, math.floor(e / 1000), r)
      add('leased', -r)
      add('open', r)
    end
    r = -1
    redis.call('HSET', lease, b, string.format('-1:%.0f:%.0f', e, s))
  elseif r < 0 and b ~= bidder and now - e > 600000 then
    redis.call('HDEL', lease, b)
  end
  if b == bidder then
    rem, exp, last = r, e, s
    state = (r < 0) and 'closed' or 'live'
  end
end

-- 2. Отчёт бидера. Повтор с тем же seq не применяется второй раз.
if seq > last then
  for i = 0, n - 1 do
    local sec, amt = ARGV[10 + 2 * i], tonumber(ARGV[11 + 2 * i])
    if state == 'live' then
      redis.call('HINCRBY', open, sec, amt)
      add('open', amt)
      add('leased', -amt)
      rem = rem - amt
    elseif state == 'none' then
      -- доля неизвестна: состояние Redis потеряно, учитываем ставки осторожно
      redis.call('HINCRBY', open, sec, amt)
      add('open', amt)
    end
    -- closed: остаток доли уже целиком учтён на шаге 1
  end
  if state == 'live' and rem < 0 then
    -- бидер потратил больше доли: это ошибка бидера, она видна в метрике over
    redis.call('HINCRBY', camp, 'over', -rem)
    add('leased', -rem)
    rem = 0
  end
  last = seq
end

-- 3. Возврат открытых ставок, по которым списание уже не придёт. Срок считается по времени
--    потока событий: пока поток стоит, release_to не растёт и деньги не возвращаются.
if rel > num(camp, 'released_to') then
  local freed, bs = 0, redis.call('HGETALL', open)
  for i = 1, #bs, 2 do
    if tonumber(bs[i]) <= rel then
      freed = freed + tonumber(bs[i + 1])
      redis.call('HDEL', open, bs[i])
    end
  end
  add('open', -freed)
  redis.call('HSET', camp, 'released_to', rel)
end

-- 4. Бидер штатно возвращает долю.
if final then
  if state == 'live' then add('leased', -rem) end
  redis.call('HSET', lease, bidder, string.format('-1:%.0f:%.0f', now, last))
  return { 0, 0, 0, num(camp, 'spent'), 0 }
end

-- 5. Выдача из свободного остатка.
local spent = num(camp, 'spent')
local free = math.min(
  num(camp, 'limit') - spent - num(camp, 'open') - num(camp, 'leased'),
  num(bal, 'limit') - num(bal, 'spent') - num(bal, 'open') - num(bal, 'leased'))
local grant = 0
if want > 0 and free > 0 and redis.call('HGET', camp, 'status') == 'active' then
  grant = math.min(want, free)
  if grant < min_grant then grant = 0 end
end
if state ~= 'live' then rem = 0 end
rem = rem + grant
add('leased', grant)
redis.call('HSET', lease, bidder, string.format('%.0f:%.0f:%.0f', rem, now + lease_ms, last))
return { rem, lease_ms, free - grant, spent, num(camp, 'pace') }
