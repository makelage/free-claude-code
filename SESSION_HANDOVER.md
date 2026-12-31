# fcc 部署方案执行状态（供新会话使用）

本文件记录 fcc 相关方案的执行进度，便于新会话快速接手。所有文件路径均相对于 `~/code/free-claude-code`。

## 已完成

### 1a+1b：速率限制短回退 + 冷却 Key 跳过
- 文件：`src/free_claude_code/providers/admission.py`、`src/free_claude_code/application/execution.py`
- `admission.py`：429 使用独立短时 backoff（base 0.5s / max 6s / jitter 0.5s），与 5xx（2s/60s）分离
- `execution.py`：`_expand_key_candidates` 展开 Key 候选时跳过 `model_cooldown.is_cooled_down` 的 Key，直接选 warm Key
- 状态：已提交并 push；mu 磁盘树版本 `g5f6101580`

### 2a+2b：Per-Key 健康追踪 + Admin 端点
- 新增 `src/free_claude_code/core/key_health.py`（`KeyHealthTracker`，记录失败次数、429 次数、最后失败原因和时间、最后成功时间）
- 新增 `/admin/api/key-health` 端点（`api/admin_routes.py`）
- `execution.py`：`_track_stream` 抓住 raw provider 异常（含 429）记录失败，不再只捕获 `ExecutionFailure`
- 状态：已提交并 push；mu 已部署

### 2c：Key-Health 状态汇聚改造（去粘滞状态）
- 删掉 `_key_status` 粘滞状态（曾导致昨天的 429 记录一直显示 rate_limited，误导用户）
- `key_health_report(settings, tracker, model_cooldown)` 现场从 `ModelCooldown` 聚合：只要该 Provider 配置的任一 Model 不在冷却，Key 即显示 healthy；仅当所有已配置 Model 全在冷却时显示 rate_limited（30 min 自动过期，不粘滞）
- 新增 `dead_suspect`：从未成功且失败 ≥3 次，仅作 UI 提示，不参与门控
- `ModelCooldown.cooled_models(provider_id, api_key_number, models)` 新增读取聚合 helper（只算已配置模型，不算 provider 全目录）
- `admin.js` 徽章渲染改用 live 聚合结果；历史区保留只读
- 状态：已提交 `5f61015` 并 push，mu 8001 已重启部署，`/admin/api/key-health` 返回新字段（`cooled_models` / `configured_models` / `dead_suspect` / `status`）

### iStoreOS fcc-mu init 脚本强化
- `/etc/init.d/fcc-mu` start() 加身份分支：caller 已是 mu（proxy/SSH 无 tty）时直接启动，避免 `su: must be run from a terminal`；root（boot/procd/cron）仍走 `/usr/bin/su mu`
- 备份：`~/fcc-mu.init.bak-20261231`（不在 `/etc/init.d/`）
- 实测：proxy 无 tty 下 `/etc/init.d/fcc-mu restart` 成功，pidfile 写入，8001 返回 200

## 已部署但待验证/注意

- mu 8001 当前进程 PID 3063（mu 身份），`/home/mu/.fcc/fcc-mu.pid`
- mu `.env`：`HTTP_CONNECT_TIMEOUT=10`、`HTTP_WRITE_TIMEOUT=10`，**无 `MODEL_FALLBACKS`**
- `MODEL=agnes/agnes-3.0-flash`；`agnes-cn` 有 3 个 key，`agnesV` 有 1 个 key
- 当前 admin 页面显示模型：`nvidia_nim/nvidia/nemotron-3.5-super-vl-120b-a12b`（provider nvidia_nim），与首选 `MODEL` 不同，需确认实际路由走哪个 provider

## 待实施（优先级排序）

### 1. 资源池切换慢（优先级高）
- 现象：客户端请求界面很久无响应；fcc key/model 轮转是**串行尝试**，每个不可用 Key/Model 都要等上游响应或 `10s connect + 10s write` 超时才切下一个，累积等待可达数十秒
- 代码链路：`execution.py:_expand_key_candidates` → `runner.py:stream_model_candidates`（串行，失败后 `application/model_fallback/decision.py:next_step` 决定 fallback）
- 建议方案：
  1. 将 `HTTP_CONNECT_TIMEOUT`/`HTTP_WRITE_TIMEOUT` 从 10s 降为更短（如 3–5s）
  2. 将 fallback 候选改为并发尝试，最快响应者胜（需改 `runner.py`）

### 2. entware(.116) → fcc 路由不通
- .116 上无 fcc 进程，也不监听 8001/8002；`.116 → .69:8001` 返回 `No route to host`
- .69 上 8001(mu) 和 8002(root) 均无来自 116 的请求记录
- 不是 fcc fallback 问题，是网络/网关层断点，待排查（gateway/hub 或防火墙）

### 3. mi11 Auto.js 崩溃循环（手机侧待操作）
- 根因：MIUI 杀掉 Auto.js 无障碍服务 → `ensureAccessibilityServiceEnabled` 抛 ScriptException → CrashCatcher 重跑 mainJD → 再崩 → 循环；截图权限失效触发自重启，满 3 次熔断杀掉 AI手机控制服务（8212 通道随之断）
- 已清理：`unify_sign_crash_catch`、dispatcher 队列锁、`screenFailedCount` 等循环/失败计数
- 待用户侧操作：重启 Auto.js 无障碍服务；MIUI 电池策略设“无限制”、多任务锁住 Auto.js；再手动启 mainJD + AI手机控制服务
- 手机当前 IP：192.168.7.18，经 iStoreOS socat 8214/8215 代理到 7.18:8212/8213

## 关键位置
- 代码库：`~/code/free-claude-code`
- mu 启动脚本：iStoreOS `/etc/init.d/fcc-mu`
- mu 日志：`/home/mu/fcc-8001.log`；root 日志：`/tmp/fcc-8002.log`
- 验证命令：`curl http://127.0.0.1:8001/admin/api/status` 和 `curl http://127.0.0.1:8001/admin/api/key-health`