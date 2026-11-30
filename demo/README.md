# Midas Replay Lab

独立的本地演示控制台。左侧 BTC、右侧 ETH，使用 ChronoFlow 导入已准备的历史订单流，连接真实的 C++ Router、Matching Engine、Gateway 和 Publisher。目录位于 `demo/`，不改动 `src/`，不包含 spread、人工订单发生器或手工下单表单。

## 启动与终止

在 **Linux 或 WSL** 的项目根目录执行。需要 Python 3.10+ 和已经编译好的 `build/bin/` 可执行文件；页面无需安装 npm、pip 包，也不依赖 CDN。Windows 可以用浏览器访问 WSL 中的服务。

```bash
bash demo/run.sh
```

终端出现 `OPEN http://127.0.0.1:8080` 后，打开这个地址，点击 **开始回放**。默认 1×：五分钟的源事件窗口对应大约五分钟实际回放，另加初始化和故障等待时间。

终止有两种方式：在启动终端按 **Ctrl+C**；或者另开终端，在项目根目录执行：

```bash
bash demo/stop.sh
```

这两种方式都会停止本次 demo 拥有的 ChronoFlow、Publisher、Gateway、Router 和 shard 实例，保留会话数据和日志。关闭浏览器标签页不会停止后台进程。脚本不会按进程名批量杀掉其他引擎。

再次执行 `bash demo/run.sh`，默认加载上次会话的数据。点击 **继续回放**，ChronoFlow 重新确认已持久化位置并续传。若上次已完成，重新握手后会确认完成；想从头再跑，点击 **新会话**，再点击 **开始回放**。

常用启动选项：

```bash
# 新建会话：保留旧数据，在新的目录从头回放
bash demo/run.sh --new-session

# 换网页端口，并自动开始 2× 回放
bash demo/run.sh --port 8088 --auto-replay --speed 2

# 将运行时写入 Linux 文件系统；原始 bundle 仍然只读
bash demo/run.sh --runtime-dir /tmp/midas-replay-lab

# 使用自选的标准化订单流和编译目录
bash demo/run.sh --bundle /absolute/path/to/bundle --build-dir /absolute/path/to/bin
```

指定了运行目录时，停止和状态查询也要使用同一个目录：

```bash
bash demo/stop.sh --runtime-dir /tmp/midas-replay-lab
python3 -B demo/cli.py status --runtime-dir /tmp/midas-replay-lab
```

第一次运行前如果缺少 native binaries，先按项目已有编译流程执行 `bash src/scripts/build.sh`；demo 会指出缺少的程序，不会在后台隐式安装或重新编译。WSL 上把运行日志和引擎数据放在 Linux 文件系统通常比放在 `/mnt/c` 更适合持续回放。

## 界面与操作

两个商品面板分别显示：

- 最近一次**实际模拟成交价**、相对于本次第一笔模拟成交的涨跌幅、成交量及成交笔数。
- K 线或收盘价走势，可选 1 秒、5 秒、10 秒周期；下方柱状图为相同周期的模拟成交量。没有成交的时间段不补造 K 线。悬停可查看 OHLC。
- 每 200 ms 更新的五档买卖盘口、档位数量和累计深度。鼠标悬停档位可查看订单数及完整八位小数数量。盘口中间的大数字是最优买卖价的中点。
- 最近 24 笔**已持久化的模拟成交**。青色/红色表示能从触发输入确认的主动买/主动卖；不能确认时保持中性色。成交 ID 和精确数量可悬停查看。
- shard 状态、当前 A/B 实例、已提交批次、已导入初始订单和回放事件数量，以及 ChronoFlow 最近一次握手确认的恢复 input 序号。

手机窄屏会将商品、盘口和成交区纵向排列；桌面保持 BTC / ETH 两列。

| 操作 | 实际行为 | 观察重点 |
| --- | --- | --- |
| 开始 / 继续回放 | 启动 C++ ChronoFlow，握手确认位置、补齐初始化并按选定速度发送 | 初始订单加载，已落盘事件增长，行情和成交变化 |
| 暂停回放 | 正常停止 ChronoFlow，保留引擎运行及其数据 | 允许在途请求落盘；继续时重新握手，不依赖浏览器保存位置 |
| 关闭引擎 | 向选定 shard 的当前实例发送 SIGTERM | 单个引擎离线，ChronoFlow 自动等待恢复 |
| 强制崩溃 | 向选定实例发送 SIGKILL | 无正常退出流程，后续验证日志恢复和重复输入处理 |
| 恢复引擎 | 启动该 shard 的同一活动实例，从当前数据目录恢复 | 新进程 PID、恢复确认位置、ChronoFlow 自动续传 |
| 计划重启 | 调用现有集群控制器，执行 A→B 或 B→A 的复制、追赶、排空和切换 | 实例字母改变，日志输出阶段与最终耗时，随后继续回放 |
| 新会话 | 停止当前会话的进程，创建新配置、新数据目录并启动空引擎 | 图表与计数清空；旧会话目录仍保留；需要再次开始回放 |

速度可以选 0.5×、1×、2×、5×；修改速度前先暂停。界面把运行操作串行化，执行中会禁用冲突按钮。计划重启短暂暂停期间，ChronoFlow 可能显示 `WAITING FOR RECOVERY`，随后重新对齐并继续。

推荐操作一次完整实验：开始回放 → 等待两个盘口出现 → 关闭 BTC → 等到等待恢复提示 → 恢复 BTC → 强制崩溃 ETH → 恢复 ETH → 对任一 shard 执行计划重启 → 等待完成。

## 数据与进度的含义

默认输入：

```text
data/replay/hyperliquid_btc_eth_20261123T135500Z_5m_v1/
```

这份数据的源时间范围是 **2026-11-23 13:55:00–14:00:00 UTC**，包含 **68,483 个初始订单、480,177 个回放事件**。数据只读。ChronoFlow 使用已有的标准化 bundle 协议，将订单直接发往 Router；Gateway 也会启动并保持原来的策略接入接口。

页面不是 Hyperliquid 历史行情播放器。订单进入本项目的 FIFO 撮合引擎后，由引擎形成盘口和成交，因此不会强求模拟结果与原交易所一致。未来使用相同格式准备的 Coinbase 数据，可通过 `--bundle` 切换；本 demo 当前要求商品仍为 BTC/ETH，分别在 shard 1/2。

**盘口**来自 Publisher 现有 TCP 查询接口。Publisher 同时真实发送 UDP 组播，保持五档、200 ms 的设计。面板中的时间年龄使用行情本身的发布时间；超过 1.5 秒、引擎离线或页面断连时明确标为 `STALE`，不会把最后一张快照当成新数据。当前 Publisher 的跨 shard 批次行为可能让一个 shard 离线时两个盘口都变旧，这是底层实际行为。

**成交和导入进度**由只读观察线程取得：先向引擎管理接口查询已提交批次和交易日志字节边界，再读取边界内的 v4 日志，校验 CRC32C，提取 replay 的 input 序号、源时间和实际成交。已可见但未确认持久化的日志尾部不会计入。checkpoint 和日志轮转都受支持；A/B 切换后按 shard 的成交 ID 去重，复制的历史不会重复显示。

浏览器显示的是**已观察到的持久化进度**，不是 Q 已发送请求数。观察器和页面以约 200 ms 频率刷新，可能落后于引擎。上方时间采用两个 shard 已观察源时间的较小值；百分比按已持久化的事件数计算，因此不必与时间百分比相同。两 shard 分别恢复，不宣称跨 shard 原子回滚。

成交和 K 线的横轴使用触发该成交的**源事件时间（UTC）**；日志左侧时间是本机运行时间。故障等待不会在历史时间轴上插入虚构成交。行情、成交和进度来自不同观测通道，页面不承诺它们组成同一原子快照。

Q 没有新增逐单回报。这个 demo 不发送额外订单、不参与 Q 的计时循环，也不改变撮合、持久化或恢复协议。日志观察是本地演示功能，依赖当前 v4 存储格式；若以后更换日志格式，需要同步更新 `feeds.py`。

## 文件与运行目录

| 文件 | 职责 |
| --- | --- |
| `run.sh` / `stop.sh` | 前台启动与按运行目录停止 |
| `server.py` | 本地 HTTP 服务、静态页面、受限操作 API、退出清理 |
| `runtime.py` | 隔离配置、进程所有权、ChronoFlow 控制、已有 A/B 集群控制器适配、日志收集 |
| `feeds.py` | bundle 索引、Publisher 协议、提交边界内的日志读取、成交去重与 OHLCV 聚合 |
| `cli.py` | 向本次 demo 请求停止或查询状态，不按名字杀进程 |
| `static/` | 无外部依赖的界面、Canvas 图表、交互和样式 |
| `tests/` | 协议单元测试、真实进程集成测试、可选 Playwright 浏览器测试 |

默认运行目录为 `demo/runtime/`，已被本目录 `.gitignore` 排除：

```text
runtime/
  demo.lock                  # 避免两个控制台同时占用同一运行目录
  control.json               # 当前服务地址与本地控制令牌；正常退出时移除
  last-session.json           # 默认恢复的会话
  run-.../
    session.json             # 数据集与本次端口
    config/                  # 独立 exchange / publisher / cluster 配置
    data/                    # 引擎日志、checkpoint、交易历史、A/B 副本
    logs/                    # 每个进程的完整 stdout/stderr；重启阶段结果
    reports/                 # ChronoFlow 的 JSON、timing.csv、recovery.csv
    events.jsonl             # 控制台事件日志
```

终端用青色、绿色、黄色、红色区分信息、成功、等待/关闭和错误；设置 `NO_COLOR=1` 可禁用颜色。Publisher 完整 200 ms 输出保存在进程日志中，页面和终端只抽样显示常规发布进度，避免淹没恢复事件。

所有 demo 端口独立分配，原 `src/config/` 文件不变。底部“运行目录与接口”可查看 Router、Gateway、Publisher 的实际端口。HTTP 仅绑定 `127.0.0.1`，控制接口校验 Host、Origin 和本次令牌。

## 验证

协议及聚合测试不需要运行引擎：

```bash
python3 -B -m unittest discover -s demo/tests -p 'test_*.py' -v
```

完整集成测试会启动自己的隔离实例，以 5× 跑完整五分钟数据，并自动停止；证据保留在输出的 `/tmp/midas-demo-integration-...` 目录：

```bash
python3 -B demo/tests/integration.py
```

覆盖暂停续传、SIGTERM/SIGKILL 恢复、两个 shard 的 A/B 重启、完整事件数、成交统计与持久化计数一致、停止脚本无遗留进程、整个控制台重启后的历史重建和新会话保留旧数据。

可选浏览器测试需要测试环境自行安装 Playwright 与 Chromium；它们不是 demo 的运行依赖。先在独立会话启动 demo，再运行：

```bash
bash demo/run.sh --runtime-dir /tmp/midas-browser-demo --port 8091 --new-session
# 另一个终端；确保 require("playwright") 可以找到测试环境的 Playwright
node demo/tests/browser.cjs
bash demo/stop.sh --runtime-dir /tmp/midas-browser-demo
```

`DEMO_URL` 可改测试地址，`DEMO_SCREENSHOTS` 可改截图目录。默认截图放在 `build/demo-validation/`。浏览器测试会实际启动/暂停回放、关闭/恢复 BTC、重启 ETH，并检查桌面与 390 px 窄屏，不要对有重要实验状态的会话运行它。

## 常见情况

- **网页端口被占用**：使用 `--port 8088`。恢复旧会话时，如果旧的内部端口被其他程序占用，先关闭占用方，或用 `--new-session` 创建新端口和新数据；不会覆盖旧数据。
- **整个终端被强杀，而不是按 Ctrl+C**：先检查旧会话的进程及日志。运行目录锁会阻止两个控制器同时启动；不要同时手动启动两个实例写同一份引擎数据。
- **提示 unfinished promotion**：这是现有集群控制器发现上次 A/B 切换留下未确认状态。demo 保留并报告它，不自动猜测哪边可以继续写。检查 `data/cluster-state.json` 和重启日志；可以使用 `--new-session` 独立开始另一次实验，旧会话留作诊断。
- **网页断线**：控制按钮暂停可用，旧数据明确标为过期。服务器恢复后页面自动重连；如果整个 demo 被停止，需要先重新运行启动脚本。
- **回放异常退出**：查看红色错误、ChronoFlow 进程日志和 `reports/`；服务异常不会伪装成回放完成。
