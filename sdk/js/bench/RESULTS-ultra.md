# BEAT JS ultra bench results (2026-12-14, branch ultra-js)

Method: `bench/bench-huge.mjs`, mock v2 server (client overhead + mock ceiling, NOT real-server ceiling), sides interleaved in rotating chunks, median of 5 reps. Both baselines every shape: naive per-op raw and competent same-shape optimally-batched raw. Sequential rows are RTT-bound; ~1.00x vs competent is physics there. VM was shared during the run (load average 3.5-4.2 on 1.5 CPUs), so p99 and absolute ops/s carry scheduler noise; ratios are the signal. Errors 0 in every row.

## Node v24.22.1

```
runtime: node v24.22.1
target: MOCK v2 (client overhead + mock ceiling, not server ceiling) scale=1 reps=5

seq GET (1000 ops/side/rep, median of 5, interleaved)
  sdk            3640 ops/s  1.09x naive  1.19x competent  p50 81us p99 9916us  cpu 19.4% rssΔ 0.38MB errors 0
  naive          3351 ops/s  p50 89us p99 11294us  cpu 17.7% rssΔ 0.38MB errors 0
  competent      3054 ops/s  p50 99us p99 11319us  cpu 20.8% rssΔ 9.34MB errors 0

seq SET (1000 ops/side/rep, median of 5, interleaved)
  sdk            3567 ops/s  0.96x naive  0.80x competent  p50 83us p99 10255us  cpu 19.9% rssΔ 3.38MB errors 0
  naive          3728 ops/s  p50 70us p99 11318us  cpu 24.8% rssΔ 0.09MB errors 0
  competent      4483 ops/s  p50 88us p99 8393us  cpu 24.4% rssΔ 2.56MB errors 0

seq INCR (1000 ops/side/rep, median of 5, interleaved)
  sdk            3784 ops/s  0.99x naive  0.95x competent  p50 80us p99 10031us  cpu 18.7% rssΔ 0.13MB errors 0
  naive          3834 ops/s  p50 82us p99 10958us  cpu 18.2% rssΔ 0.13MB errors 0
  competent      3977 ops/s  p50 75us p99 10044us  cpu 19.4% rssΔ 0.88MB errors 0

mixed seq GET/SET/INCR/GET (2000 ops/side/rep, median of 5, interleaved)
  sdk            4192 ops/s  1.10x naive  1.14x competent  p50 75us p99 8879us  cpu 21.5% rssΔ 5.72MB errors 0
  naive          3810 ops/s  p50 73us p99 8558us  cpu 17.5% rssΔ 4.25MB errors 0
  competent      3675 ops/s  p50 79us p99 10549us  cpu 18.6% rssΔ 5.72MB errors 0

pipeline-10 GET (4000 ops/side/rep, median of 5, interleaved)
  sdk           48095 ops/s  3.72x naive  1.05x competent  p50 106us p99 7977us  cpu 33.5% rssΔ -0.29MB errors 0
  naive         12930 ops/s  p50 207us p99 12562us  cpu 29% rssΔ 0MB errors 0
  competent     45908 ops/s  p50 101us p99 2311us  cpu 27.3% rssΔ 0.38MB errors 0

pipeline-100 GET (8000 ops/side/rep, median of 5, interleaved)
  sdk          270330 ops/s  10.76x naive  1.36x competent  p50 252us p99 9458us  cpu 25.8% rssΔ 0MB errors 0
  naive         25118 ops/s  p50 1855us p99 15313us  cpu 44% rssΔ 0MB errors 0
  competent    198590 ops/s  p50 252us p99 9936us  cpu 20.1% rssΔ 0.63MB errors 0

pipeline-1000 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk          256251 ops/s  11.56x naive  0.72x competent  p50 1906us p99 14004us  cpu 10.7% rssΔ 0MB errors 0
  naive         22160 ops/s  p50 19795us p99 64641us  cpu 37.5% rssΔ 0MB errors 0
  competent    357403 ops/s  p50 1708us p99 15063us  cpu 13.6% rssΔ 0.75MB errors 0

batch-100 GET (8000 ops/side/rep, median of 5, interleaved)
  sdk          113739 ops/s  6.45x naive  0.86x competent  p50 271us p99 12991us  cpu 12.3% rssΔ 0MB errors 0
  naive         17622 ops/s  p50 2240us p99 15861us  cpu 35.1% rssΔ 0.08MB errors 0
  competent    132263 ops/s  p50 314us p99 12168us  cpu 14% rssΔ 0MB errors 0

concurrent-64 GET 1conn (4096 ops/side/rep, median of 5, interleaved)
  sdk           59665 ops/s  4.30x naive  0.83x competent  p50 342us p99 12814us  cpu 28.9% rssΔ 7.22MB errors 0
  naive         13887 ops/s  p50 1827us p99 15169us  cpu 30.2% rssΔ 8.79MB errors 0
  competent     71955 ops/s  p50 258us p99 12891us  cpu 26.3% rssΔ 4.38MB errors 0

concurrent-256 GET 1conn (16384 ops/side/rep, median of 5, interleaved)
  sdk          166260 ops/s  7.47x naive  0.98x competent  p50 725us p99 13738us  cpu 24.4% rssΔ 0.29MB errors 0
  naive         22266 ops/s  p50 12054us p99 31094us  cpu 37.7% rssΔ 0.54MB errors 0
  competent    170016 ops/s  p50 526us p99 15024us  cpu 18% rssΔ 4.98MB errors 0

concurrent-1024 GET 1conn (32768 ops/side/rep, median of 5, interleaved)
  sdk          179657 ops/s  8.29x naive  1.01x competent  p50 2252us p99 38782us  cpu 25.3% rssΔ 2.19MB errors 0
  naive         21661 ops/s  p50 39893us p99 83377us  cpu 37.8% rssΔ 30.71MB errors 0
  competent    178268 ops/s  p50 2628us p99 16611us  cpu 21.4% rssΔ 34.21MB errors 0

pool8 256 workers GET (16384 ops/side/rep, median of 5, interleaved)
  sdk          226345 ops/s  10.29x naive  3.30x competent  p50 687us p99 8520us  cpu 30.3% rssΔ 5.07MB errors 0
  naive         21987 ops/s  p50 6106us p99 39360us  cpu 43% rssΔ 6.73MB errors 0
  competent     68546 ops/s  p50 1114us p99 42453us  cpu 45.2% rssΔ 5.57MB errors 0

pubsub publish-100 -> 1 subscriber (deliveries/s) (6400 ops/side/rep, median of 5, interleaved)
  sdk           19768 ops/s  1.23x naive  1.11x competent  p50 2520us p99 16290us  cpu 40.1% rssΔ -2.36MB errors 0
  naive         16018 ops/s  p50 3568us p99 16659us  cpu 35.3% rssΔ 0MB errors 0
  competent     17757 ops/s  p50 3444us p99 15380us  cpu 27.5% rssΔ 0MB errors 0

done.
```

## Bun 1.4.4

```
runtime: bun 1.4.4
target: MOCK v2 (client overhead + mock ceiling, not server ceiling) scale=1 reps=5

seq GET (1000 ops/side/rep, median of 5, interleaved)
  sdk            6649 ops/s  0.94x naive  0.94x competent  p50 69us p99 1112us  cpu 37.1% rssΔ 2.83MB errors 0
  naive          7070 ops/s  p50 66us p99 742us  cpu 27.3% rssΔ -1.68MB errors 0
  competent      7060 ops/s  p50 65us p99 1348us  cpu 29.3% rssΔ -1.68MB errors 0

seq SET (1000 ops/side/rep, median of 5, interleaved)
  sdk            6181 ops/s  0.69x naive  0.91x competent  p50 68us p99 1115us  cpu 33.7% rssΔ 0.78MB errors 0
  naive          8920 ops/s  p50 63us p99 175us  cpu 41.3% rssΔ 3.46MB errors 0
  competent      6800 ops/s  p50 63us p99 1769us  cpu 23% rssΔ 0.78MB errors 0

seq INCR (1000 ops/side/rep, median of 5, interleaved)
  sdk            7168 ops/s  0.88x naive  0.86x competent  p50 70us p99 507us  cpu 31.1% rssΔ -0.94MB errors 0
  naive          8109 ops/s  p50 63us p99 440us  cpu 28.2% rssΔ -0.8MB errors 0
  competent      8372 ops/s  p50 64us p99 384us  cpu 30.1% rssΔ -0.8MB errors 0

mixed seq GET/SET/INCR/GET (2000 ops/side/rep, median of 5, interleaved)
  sdk            5445 ops/s  1.04x naive  0.89x competent  p50 62us p99 2084us  cpu 22.7% rssΔ 2.91MB errors 0
  naive          5242 ops/s  p50 61us p99 3918us  cpu 18.5% rssΔ -1.96MB errors 0
  competent      6095 ops/s  p50 61us p99 840us  cpu 19.3% rssΔ 3.04MB errors 0

pipeline-10 GET (4000 ops/side/rep, median of 5, interleaved)
  sdk           31272 ops/s  2.17x naive  0.65x competent  p50 74us p99 12725us  cpu 18.8% rssΔ -3.37MB errors 0
  naive         14427 ops/s  p50 168us p99 13707us  cpu 24.9% rssΔ 2.47MB errors 0
  competent     47994 ops/s  p50 93us p99 2772us  cpu 23.7% rssΔ -0.59MB errors 0

pipeline-100 GET (8000 ops/side/rep, median of 5, interleaved)
  sdk          170417 ops/s  9.12x naive  1.04x competent  p50 208us p99 12505us  cpu 14.5% rssΔ 0.04MB errors 0
  naive         18682 ops/s  p50 1815us p99 16595us  cpu 28.3% rssΔ 0.16MB errors 0
  competent    164588 ops/s  p50 211us p99 20914us  cpu 15.1% rssΔ 0.16MB errors 0

pipeline-1000 GET (12000 ops/side/rep, median of 5, interleaved)
  sdk          579426 ops/s  20.32x naive  1.87x competent  p50 1485us p99 3993us  cpu 23.7% rssΔ 3.9MB errors 0
  naive         28519 ops/s  p50 13361us p99 45103us  cpu 38.8% rssΔ 3.23MB errors 0
  competent    310307 ops/s  p50 1458us p99 12394us  cpu 20.4% rssΔ 3.9MB errors 0

batch-100 GET (8000 ops/side/rep, median of 5, interleaved)
  sdk          205151 ops/s  6.77x naive  0.75x competent  p50 184us p99 12260us  cpu 21.1% rssΔ -3.69MB errors 0
  naive         30309 ops/s  p50 2253us p99 10893us  cpu 46.1% rssΔ 1.36MB errors 0
  competent    273943 ops/s  p50 202us p99 11955us  cpu 22.8% rssΔ -3.57MB errors 0

concurrent-64 GET 1conn (4096 ops/side/rep, median of 5, interleaved)
  sdk          193440 ops/s  7.08x naive  1.69x competent  p50 301us p99 1421us  cpu 91.5% rssΔ 1.88MB errors 0
  naive         27337 ops/s  p50 891us p99 13483us  cpu 61.4% rssΔ 1.74MB errors 0
  competent    114487 ops/s  p50 221us p99 13235us  cpu 33.7% rssΔ 1.13MB errors 0

concurrent-256 GET 1conn (16384 ops/side/rep, median of 5, interleaved)
  sdk          216676 ops/s  9.98x naive  1.51x competent  p50 756us p99 12370us  cpu 38.6% rssΔ -1.04MB errors 0
  naive         21702 ops/s  p50 12974us p99 30809us  cpu 40.9% rssΔ -3.39MB errors 0
  competent    143426 ops/s  p50 808us p99 14643us  cpu 20.4% rssΔ 3.59MB errors 0

concurrent-1024 GET 1conn (32768 ops/side/rep, median of 5, interleaved)
  sdk          153821 ops/s  6.37x naive  0.93x competent  p50 2411us p99 21971us  cpu 21.7% rssΔ -1.91MB errors 0
  naive         24162 ops/s  p50 37939us p99 92431us  cpu 44.6% rssΔ 2.09MB errors 0
  competent    165767 ops/s  p50 2947us p99 19651us  cpu 22.1% rssΔ 0.41MB errors 0

pool8 256 workers GET (16384 ops/side/rep, median of 5, interleaved)
  sdk          142232 ops/s  5.82x naive  2.05x competent  p50 713us p99 14062us  cpu 36.6% rssΔ 5.97MB errors 0
  naive         24419 ops/s  p50 5171us p99 32502us  cpu 40.5% rssΔ 6.22MB errors 0
  competent     69339 ops/s  p50 1410us p99 16091us  cpu 35.6% rssΔ 6.54MB errors 0

pubsub publish-100 -> 1 subscriber (deliveries/s) (6400 ops/side/rep, median of 5, interleaved)
  sdk           13305 ops/s  1.08x naive  0.89x competent  p50 4207us p99 21320us  cpu 25.1% rssΔ 3.07MB errors 0
  naive         12370 ops/s  p50 4800us p99 22213us  cpu 30.2% rssΔ 3.07MB errors 0
  competent     14868 ops/s  p50 3225us p99 16564us  cpu 32.4% rssΔ -20.66MB errors 0

done.
```

## Scale smoke (mock, local)

```
node bench/scale-v2.mjs --levels 100,500,1000 --ops-per-conn 6
level 100: connected 100/100 3602 ops/s errors 0 HELD
level 500: connected 500/500 9293 ops/s errors 0 HELD
level 1000: connected 1000/1000 9445 ops/s errors 0 HELD
```

Big-scale proof (10k-50k connections) belongs in CI against the real server with raised limits: `BEAT_ADDR=... node bench/scale-v2.mjs --levels 100,500,1000,2000,5000,10000,20000,50000 --out scale.json`. The bench exits nonzero if any level is not fully held.
