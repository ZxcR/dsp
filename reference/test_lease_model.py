"""Случайная проверка скриптов раздачи бюджета на настоящем Redis.

Модель сама помнит, что произошло на самом деле, и на каждом шаге сверяет с Redis.
Сбои: смерть бидера, потеря ответа, повтор запроса, дубли и опоздание списаний,
остановка потока событий, событие раньше отчёта, цена списания ниже ставки,
простой бидера и смена срока доли с 10 секунд на минуту.

Запуск: redis-server --port 6399 --save "" & python3 reference/test_lease_model.py
"""
import heapq
import pathlib
import random
import sys

import redis

ROOT = pathlib.Path(__file__).resolve().parent.parent / "services/budgeter/internal/lua"
R = redis.Redis(port=int(sys.argv[1]) if len(sys.argv) > 1 else 6399, decode_responses=True)
SYNC = R.register_script((ROOT / "sync_lease.lua").read_text())
SETTLE = R.register_script((ROOT / "settle.lua").read_text())

LEASE_MS, IDLE_LEASE_MS, WINDOW, SAFETY_MS = 10_000, 60_000, 70, 200


class Bidder:
    """Поведение бидера, которого требует спецификация."""

    def __init__(self, name):
        self.name, self.seq = name, 0
        self.avail, self.until = 0, 0       # локальный остаток и срок доли
        self.unreported = {}                # секунда -> сумма, ещё не вошло ни в один отчёт
        self.inflight = None                # (seq, отчёт) без подтверждения

    def bid(self, now, price):
        if now >= self.until or self.avail < price:
            return False
        self.avail -= price
        s = now // 1000
        self.unreported[s] = self.unreported.get(s, 0) + price
        return True


def run(seed, steps=900, late_share=0.03, outage=None, limit=4_000_000, balance=6_000_000):
    rnd = random.Random(seed)
    R.flushdb()
    tag = "{a:1}"
    camp, opn, lease, bal = f"{tag}:c:7:d", f"{tag}:c:7:d:open", f"{tag}:c:7:d:lease", f"{tag}:bal"
    R.hset(camp, mapping=dict(limit=limit, spent=0, open=0, leased=0, released_to=0, status="active", pace=10**6))
    R.hset(bal, mapping=dict(limit=balance, spent=0, open=0, leased=0))
    now, wm = 1_000_000_000, 1_000_000                  # мс и секунды
    bidders, born = [Bidder(f"b{i}") for i in range(5)], 5
    events, bids, billed, late, uid = [], {}, 0, 0, 0
    stats = dict(crash=0, lost=0, dup=0, late=0, early=0)

    for step in range(steps):
        now += 250
        down = outage and outage[0] <= step < outage[1]
        for b in bidders:                               # ставки
            busy = (step // 400 + int(b.name[1:])) % 3      # у бидера бывают минуты без спроса
            for _ in range(rnd.randrange(6) if busy else 0):
                price = rnd.randrange(2_000, 9_000)
                if b.bid(now, price):
                    uid += 1
                    bids[uid] = [now // 1000, price, "open"]
                    if rnd.random() < 0.35:             # будет показ и списание
                        slow = rnd.random() < late_share
                        bids[uid].append(slow)
                        d = rnd.randrange(75_000, 140_000) if slow else int(rnd.expovariate(1 / 2500))
                        clear = price if rnd.random() < 0.8 else int(price * rnd.uniform(0.5, 1))
                        heapq.heappush(events, (now + d, uid, clear))
                        if rnd.random() < 0.1:
                            heapq.heappush(events, (now + d + rnd.randrange(5000), uid, clear))
        if not down:                                    # поток событий
            while events and events[0][0] <= now:
                _, u, clear = heapq.heappop(events)
                sec, price, st, slow = bids[u]
                res = SETTLE(keys=[camp, opn, bal, f"{tag}:seen:{u}"], args=[sec, price, clear, 86_400])
                if st == "billed":
                    assert res == 0, "дубль учтён дважды"
                    stats["dup"] += 1
                else:
                    assert res == 1 or (res == 2 and slow), "списание пришло вовремя, а деньги уже возвращены"
                    bids[u][2] = "billed"
                    billed += clear
                    if res == 2:
                        late += clear
                        stats["late"] += 1
                    elif int(R.hget(opn, sec) or 0) < 0:
                        stats["early"] += 1             # списание пришло раньше отчёта бидера
            wm = now // 1000
        for b in bidders:                               # синхронизация раз в секунду
            if step % 4 != int(b.name[1:]) % 4:
                continue
            if b.inflight is None:
                left = b.avail if now < b.until else 0
                if not b.unreported and left > 9_000:   # простой: обычную долю не продлевать, пусть истечёт
                    continue
                b.seq += 1
                b.inflight, b.unreported = (b.seq, b.unreported), {}
            seq, rep = b.inflight
            # ставок не было: доля в одну ставку на минуту, иначе обычная доля на 10 секунд
            idle = not rep and not b.unreported
            left = max(b.avail, 0) if now < b.until else 0
            want = max(0, (9_000 if idle else 60_000) - left)
            args = [now, wm - WINDOW, IDLE_LEASE_MS if idle else LEASE_MS, b.name, seq, want, 9_000, 0, len(rep)]
            for s, a in rep.items():
                args += [s, a]
            res = SYNC(keys=[camp, opn, lease, bal], args=args)
            if rnd.random() < 0.08:                     # ответ потерян, отчёт повторится с тем же seq
                stats["lost"] += 1
                continue
            b.inflight = None
            b.avail = int(res[0]) - sum(b.unreported.values())
            b.until = now + int(res[1]) - SAFETY_MS
        if rnd.random() < 0.01:                         # бидер умер, на его место пришёл новый
            stats["crash"] += 1
            bidders[rnd.randrange(5)] = Bidder(f"b{born}")
            born += 1

        # истина: списано + живые открытые ставки + то, что бидеры ещё могут потратить
        h = {k: int(v) for k, v in R.hgetall(camp).items() if k not in ("status",)}
        a = {k: int(v) for k, v in R.hgetall(bal).items()}
        assert h["spent"] == billed == a["spent"], "расход разошёлся"
        assert h.get("over", 0) == 0, "бидер потратил больше доли"
        horizon = h["released_to"]
        exposure = sum(b[1] for b in bids.values() if b[2] == "open" and b[0] > horizon)
        spendable = sum(max(0, b.avail) for b in bidders if now < b.until)
        assert billed + exposure + spendable <= limit + late, f"перерасход на шаге {step}"
        assert h["spent"] + h["open"] + h["leased"] <= limit + late, f"инвариант нарушен на шаге {step}"
        assert sum(map(int, R.hvals(opn))) == h["open"] == a["open"] and h["leased"] == a["leased"]
    return billed, late, h, stats


if __name__ == "__main__":
    tot = dict(crash=0, lost=0, dup=0, late=0, early=0)
    worst, used = 0.0, []
    N = 30
    for s in range(N):
        out = (300, 1100) if s % 3 == 0 else None    # поток стоит 200 секунд
        billed, late, h, st = run(s, steps=2600, outage=out)
        worst = max(worst, (billed - 4_000_000) / 4_000_000 * 100)
        used.append(billed / 4_000_000 * 100)
        for k in tot:
            tot[k] += st[k]
    print(f"прогонов {N}, инвариант выдержан; смертей бидера {tot['crash']}, потерянных ответов {tot['lost']}, "
          f"дублей {tot['dup']}, списаний раньше отчёта {tot['early']}, опоздавших {tot['late']}; "
          f"худший перерасход {max(worst, 0):.3f} %, бюджет израсходован на {min(used):.1f}–{max(used):.1f} %")
