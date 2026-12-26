-- The campaign of testdata/contracts/snapshot, with numbers of its own.
INSERT INTO advertiser (id, name, timezone) OVERRIDING SYSTEM VALUE VALUES (7, 'a', 'Europe/Moscow');
INSERT INTO campaign (id, advertiser_id, name, status, goal, goal_price_micros, max_bid_micros,
    daily_budget_micros, total_budget_micros, pacing, freq_count, freq_hours, targeting, starts_at, ends_at, version)
OVERRIDING SYSTEM VALUE VALUES (1, 7, 'c', 'active', 'cpc', 5000000, 100000, 1000000000, 9000000000, 'asap', 3, 24,
    '{"regions":["RU-MOW"],"device_types":[4],"os":["Android"],"languages":["ru"],"iab_categories":["IAB1"],
      "exchange_ids":[1],"hours":[0,167],"domains_allow":["a.example"],"domains_deny":["b.example"],
      "segments_any":[11],"segments_none":[12]}',
    '2026-01-01T00:00:00Z', '2027-01-01T00:00:00Z', 4);
INSERT INTO creative (id, campaign_id, width, height, image_url, landing_url, adomain, iab_categories, erid, moderation)
OVERRIDING SYSTEM VALUE VALUES (2, 1, 300, 250, 'https://cdn.example/a.jpg', 'https://adv.example/', 'adv.example',
    '{IAB1-1}', 'e1', 'approved');
INSERT INTO kill_switch (engaged, version) VALUES (true, 2);
