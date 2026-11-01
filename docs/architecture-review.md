# zen 代理池 —— 架构与模块设计评审（v2 · 单目标站）

> **历史文档**：本文写于单目标（OpenCode）阶段。多租户改造后，通用池设计以
> [proxy-pool.md](proxy-pool.md) 和 [tenant-api.md](tenant-api.md) 为准；本文保留
> 作为探测、slot、S1–S5 分类的早期推导记录。

> 范围变更：**只针对一个目标站**，不做多站点信誉矩阵。
> 这个约束是**净收益**，不是妥协——它让池模型从二维矩阵退化成一维集合，并且允许你把风控判定从"通用启发式"升级成"对该站的精确识别"。
> 本文档只做设计。涉及 mihomo / ip-api.com 的事实已核对官方文档（见 §8）。

---

## 0. 单站点带来的四个实质简化（先说收益）

| 维度 | 多站点 | 单站点（本设计） |
|---|---|---|
| 池模型 | `{exit_ip} × {host}` 二维矩阵 | **`{exit_ip}` 一维集合** ✅ 你原图的模型现在是正确的 |
| 信誉存储 | `score(ip, host)` 字典 | 每个 IP 一个标量 `score` + 状态机 |
| 黑名单 | 全局长冷却 + ip×host 短冷却两层 | **一层**：`BANNED(until)` |
| 风控判定 | 只能写通用规则（403/CF 盾关键字） | **可以精确硬编码该站的签名** ✅ |
| 探测靶点 | 需中立的 `generate_204` | **直接用目标站本身**（RTT 更贴近真实体验） ✅ |
| 新增能力 | — | **出口级限速**（单站才能算出精确的 per-IP 配额） ✅ |

### 单站点反而让归因变得更重要（唯一代价）

多站点时误封一个 IP，还有别的 IP 对别的站可用；**单站点时误封 = 直接砍掉一份容量，且没有冗余**。所以：

- `ban_exit_ip` 的判定必须严格（§2 P0-2）
- 必须有**封禁熔断**：单轮/单位时间内封禁数超过池规模的 X% → 停止封禁 + 告警（这几乎必然是规则写错了）
- 必须有**复活机制**：`BANNED` 到期后自动回到 `CANDIDATE` 复探，而不是永久丢弃

---

## 0.5 实测结论（已用真实订阅 + mihomo v1.19.32 验证）

脚本：`scripts/dev/step1_bind_test.py`、`scripts/dev/step1b_stability_race.py`

| 验证项 | 实测结果 | 结论 |
|---|---|---|
| 端口能否 = 独立出口 | 6/6 slot 各自出 IP，得到 3 个不同 exit_ip | **方案 B 成立** |
| 单端口 + `PUT /proxies` 竞态 | **2 线程即 50% 错配**（12 样本错 6） | **方案 A 必须排除**（P0-1 实证） |
| 同配置 reload | 返回 24ms，端口不可连窗口 **0ms**，在途请求 0 失败 | reload 抖动可忽略 |
| **listener 全量重排** reload | 新端口 **28ms** 就绪，旧 slot 0 失败 | **方案 B 的"唯一痛点"基本不存在** |
| listener 增 / 删 | 新增 25ms 可用；移除 311ms 关闭 | 可随时动态调整槽位 |
| exit_ip 稳定性 | 静态节点 4/4 一致；WARP 类 vless 节点 **4 次采样 4 个不同 IP** | **必须区分静态/动态出口** |
| Stage1 全量筛耗时 | 串行 → 361 节点约 **809s**；并发 16 → 约 **59s** | **必须并发**，串行不可接受 |
| exit_ip 去重收益 | 8 个节点 → 仅 **2** 个出口 IP（6 个节点共享 1 个） | 去重极其必要 |

> **最重要的一条**：实测中出现了**动态出口节点**（同一 slot 每次连接出口 IP 都不同）。
> 这直接推翻了原设计的两处假设，详见 §2.1。

---

## 1. P0-1（最关键）：谁来"指定节点"？

你的第 4 步隐含假设：*网关能决定"这一次请求走哪个节点"*。
**这在 mihomo 单端口模式下不成立**，必须先解决，否则后续模块全部空中楼阁。

mihomo 的出口选择发生在**内核路由阶段**（`mode` + `rules` / 策略组），业务 HTTP 请求里没有任何标准字段能让 mihomo 识别"请走 `JP-01`"。

| 方案 | 机制 | 每请求选节点 | 并发安全 | 评价 |
|---|---|---|---|---|
| **A. 单端口 + `PUT /proxies/{组}`** | 改 select 组当前节点 | ❌ | ❌ **竞态** | **禁止用于并发业务** |
| **B. 每节点一个 listener** | `listeners[].proxy` 直连指定节点 | ✅ | ✅ | ✅ **推荐** |
| **C. 一节点一实例 / 网关自持上游** | N 个 mihomo 进程各自 `mixed-port` | ✅ | ✅ | 长期最优，无重载抖动 |

### 方案 A 的竞态（为什么必须排除）

```
T0  网关决定：本请求用 X → PUT /proxies/POOL {"name":"X"}
T1  请求进内核，读到组状态 = X            ✅
T2  并发请求 PUT {"name":"Y"}   ← 组状态被全局改写
T3  T0 的连接在复用/重试 → 实际走了 Y
    而池里记录 "本请求出口 = X_IP" → ban_exit_ip(X_IP)
    → 误杀无辜 IP，真脏 IP 还在池里
```

`urltest`/`fallback` 组还会按 `interval` 自动换节点，你根本拦不住；`select` 组一旦有"忘记设置"的请求就静默走错。

> **硬性结论：不要用"单端口 + 动态切组"做代理池。**

### 方案 B：`端口 = 出口 IP`

```yaml
listeners:
  - name: slot-00
    type: mixed
    port: 30000
    listen: 127.0.0.1
    proxy: JP-01        # 该端口所有流量强制走 JP-01，不看 rules / mode
  - name: slot-01
    type: mixed
    port: 30001
    listen: 127.0.0.1
    proxy: US-07
```

网关的角色从"转发器"变成**"槽位分配器 (slot allocator)"**：

- 池有 N 个健康 IP → 开 N 个 slot 端口（或固定预留 M ≥ N 个）
- 网关按 轮转 / 最少占用 / 会话亲和 选一个 slot，打到 `127.0.0.1:3000X`
- 风控命中 → 封的是**该端口对应的 exit_ip**，与其它 slot 完全隔离

> ✅ **实测已推翻原先的担忧**：listener 全量重排后 reload 仅 **28ms**，端口不可连窗口 0ms，在途请求 0 失败（见 §0.5）。
> **方案 B 不需要双实例滚动、不需要槽位预留、不需要分批轮换** —— 实现复杂度大幅下降。
> 仅保留两个低成本保险：reload 失败自动回滚上一版 config、reload 后回读 `GET /proxies` 校验绑定生效。

---

## 2. 硬伤清单（P0：不改就出错）

| # | 问题 | 后果 | 修法 |
|---|---|---|---|
| **P0-1** | 网关无法"按请求指定节点" | 记录出口与真实出口错配，封错 IP | `EgressSlot` 模型（§1 方案 B/C） |
| **P0-2** | "响应命中风控 ⇒ 当前出口 IP 脏" 不成立 | 误封健康 IP → 池萎缩 → 池空 | **风控信号规范 §2.2** |
| **P0-3** | 订阅节点没有 `exit_ip`，只有"能连上" | 无法"按 exit_ip 分组" | 两阶段探测（§4.2） |
| **P0-4** | 风控常体现在**响应体**（`IP Blocked`/challenge HTML），而代理层会吃掉 body | 判定引擎拿不到依据 | 网关必须**旁路 tee 复制响应体** |
| **P0-5** | 探测客户端会继承 `HTTP_PROXY` 环境变量 | `exit_ip` 全部变成上游代理的 IP，模块**静默全错** | 显式 `trust_env=False` / 清空 proxy |
| **P0-6** | ip-api 免费版 **45 req/min**，持续超限**永久封你的 IP** | 探测能力归零，且不可恢复 | 令牌桶 + `X-Rl/X-Ttl` 自适应 + geo 缓存 |
| **P0-7** | 存在**动态出口**节点（每次连接换 IP，实测 4/4 全不同） | "按 exit_ip 去重"无意义、"按 IP 封禁"无效 | **封禁单元改为 slot**，见 §2.1 |
| **P0-8** | Stage1 串行扫 361 节点需 **809s** | 池刷新慢到不可用 | 并发 16 → **59s**（实测） |

### 2.1 封禁单元是 slot，不是 exit_ip（实测推翻原设计）

原设计第 3 步"按 exit_ip 分组"+ 第 4 步"`ban_exit_ip(current_ip)`"都隐含一个假设：**exit_ip 稳定且能唯一标识一个节点**。实测两条都不成立：

| 节点类型 | 实测表现 | 按 IP 去重 | 按 IP 封禁 |
|---|---|---|---|
| **静态出口**（直出 `server` 即出口，如 `http`/`socks5` 直连型） | 4 次采样 IP 完全一致 | 有效 | 有效 |
| **动态出口**（WARP / NAT 池 / 中转，实测 vless 节点 4 次 4 个 IP） | 每次都变 | 无意义 | **完全无效**：封了 A 下次出 B |

而同一个 exit_ip 又会被**多个节点共享**（实测 8 节点里 6 个共享 `198.2.214.3`）——按 IP 封禁会连带杀掉 6 个节点。

**修正后的模型：**

```
封禁/降级/熔断的操作对象 = slot（= 一个节点绑定）
 exit_ip 的角色降级为：观测元数据 + 去重辅助 + 地理/ASN 准入判断
```

```python
class ExitMode(Enum):
    STATIC  = "static"    # 可去重、可按 IP 封禁、可做会话粘滞
    DYNAMIC = "dynamic"   # 天然轮换 IP → 抗封能力强，但不可按 IP 追踪
```

由此得到一条反直觉但重要的用法：

- **静态出口**：适合**会话粘滞**场景（登录态、需要固定 IP 的业务）
- **动态出口**：适合**高并发抓取**场景（每次请求天然换 IP，最难被封）→ 这类节点应作为"抗封层"保留若干个，而不是被去重逻辑删掉

> 因此去重规则要写成：**静态出口按 exit_ip 去重（每 IP 留主+备）；动态出口按节点数限量保留（如 3~5 个），不参与 IP 去重。**

### 2.2 风控信号规范（正式判定表）

目标站为 opencode.ai 的免费层（`/zen` v1 lane 与 `/inference` v2 lane）。
以下匹配串已对照上游实现与 `opencode2api` 源码核实，**不要凭印象改**。

#### 2.2.1 四条信号

| 编号 | 触发条件（精确） | 归因 | 处置 |
|---|---|---|---|
| **S1** | `type == "FreeTierError"` **且** message 含 `abusive traffic from this IP address` 或 `aren't available from your current network` | **出口 IP 被标记**（唯一 IP 级信号） | **踢 slot**（长冷却 + 复探才能回池） |
| **S2** | `type == "FreeTierError"`（不匹配 S1 的网络措辞） | **你自己的客户端协议错** | 不处置 slot；告警 + 拉响熔断 |
| **S3** | `type == "FreeUsageLimitError"`；或 body 命中 quota 标记；或 HTTP 429 | **出口 IP 的每日免费额度** | 不踢 slot；**冷却整个 slot 到 Retry-After（上限 24h）** |
| **S4** | 5xx / 连接超时 / 首字节超时 | **出口可用性** | 短冷却，不踢 |
| **S5** | 其余 4xx（文案不认识，如裸 HTML 403） | **归因不清** | 走 §2.2.5 消歧，**不猜** |

S3 的 quota 标记串（与 `opencode2api/rotation.go:60` 的 `quotaError()` 保持同源，建议直接复用此列表）：

```
insufficient_quota   quota_exceeded   quota exceeded   quota exhausted
rate_limit           rate limit       rate-limit
usage_limit          usage limit
insufficient balance credit balance is too low
额度不足              配额已用尽
```

以及：**任何 429 都直接算 S3**。

> **已实现**：`historical OpenCode policy (removed)`（纯函数 `classify()` / `decide()` / `parse_retry_after()`），
> 单测 `tests/test_risk.py`（33 条，含真实抓包 fixture）。运行：
> `python -m unittest discover -s tests -t .`
>
> 其中两条是防事故的回归保护：
> 1. 真实 S1 报错体的 message 里含**真实换行**（JSON 本身非法），解析退化后仍必须判成 S1；
> 2. `FreeTierError` + 工具/session 形状措辞必须判成 **S2，绝不可判成 S1**。

#### 2.2.2 为什么 S2 必须单独拆出来（最容易踩的坑）

上游的 `403 FreeTierError` **不是 IP 封禁专用码**。同一个错误码还用于以下**与 IP 无关**的闸门：

| 位置（opencode2api 源码） | 触发原因 |
|---|---|
| `upstream.go:464` | v2 `/inference` 要求的 core tools 缺失或形状不对 |
| `upstream.go:481` | tool definitions（name/description/JSON schema）不符合官方客户端快照 |
| `upstream.go:922` | `shapeKeyBody` 归一化后仍不是 agent 形状 |
| `upstream.go:1290` | `ses_` / `x-opencode-request` / `prj_*` 形状不对 |
| `request.go:178,186,200` | 同上，session / request id 校验 |

> **所以只按 `type == "FreeTierError"` 就踢 IP，会造成"自己的客户端改坏一次 → 池子被批量踢空"。**
> 必须匹配到 `abusive traffic from this IP address` / `aren't available from your current network` 才算 S1。

#### 2.2.3 为什么 S3 改成 slot 级冷却

2026-10-23 实测纠正了早期假设：免费额度是**按出口 IP** 的，不是按模型。

- 同一个本机出口：第一次 `glm` 返回 200，第二次 `glm`、`deepseek`、`big-pickle` 全部 429，
  且 `Retry-After` 约 20 小时，计算出的恢复点是次日 08:00 HKT（00:00 UTC）。
  这是上游 `Retry-After` 指向的时间，不代表官方承诺固定每日重置；OpenCode 已有“到点不重置”的 issue。
- HK 直连、10 个全新的美国代理 IP，全部 429；换模型无效。
- 因此按“IP + 模型”拆分会让一个已经耗尽的出口被其他模型反复试探，既浪费请求又拉长延迟。

但 429 **不是 IP 滥用**，不能 `kick_slot`/`ban`：只做临时冷却，`until` 取 `Retry-After`（上限 24h），到期自动回池。

> 一句话：**S1 是 IP 滥用，踢；S3 是出口额度，冷却整个 slot。**

#### 2.2.4 处置矩阵（信号 × 出口类型）

单有信号表还不够：同一个 S1 落到静态出口和动态出口上，正确动作相反（见 §2.1）。

| 信号 | 静态出口 | 动态出口 |
|---|---|---|
| **S1**（IP 被标记） | **踢 slot**；该 exit_ip 记录入 `banned_ips` | **不踢 slot**；仅计一次 `s1_streak`，连续 ≥5 次才降级（说明整段被标记） |
| **S2** | 不动 | 不动 |
| **S3** | 不动 slot；暂停模型 | 同左 |
| **S4** | 短冷却 15→120s | 短冷却 15→120s |

理由：动态出口下次连接就是新 IP，而这个节点恰恰是最抗封的一层——把它当"坏节点"删掉是本末倒置。

#### 2.2.5 消歧流程（只在归因不确定时启用）

```
S4 / 模糊 403 / 无 Retry-After 的 429
        │
        ├─ 有 Retry-After 且 ≤ 120s → 同 IP 等 Retry-After 后重试（不换、不踢）
        │
        └─ 否则：换一个 slot（选不同 exit_ip）重放同一请求（最多 1 次）
                 ├─ 新 slot 成功 → 前一个出口有问题 → 按 S1/静态规则处置
                 └─ 新 slot 同样失败 → 不是 IP 问题 → 归为 S3 或 S2，不动池
```

S1 因为匹配串很具体，**不需要消歧，可直接处置**。消歧只用于"看起来像风控、其实说不清"的那一类。

#### 2.2.6 冷却时长与回池条件

| 类别 | 冷却 | 回池条件 |
|---|---|---|
| S1 静态出口 | **1h 起，翻倍至 6h 封顶** | **必须复探确认**（打一次该站轻量页），不能只靠 TTL 到期——被标记的 IP 往往一直标着 |
| S1 动态出口降级 | 15min | TTL 到期即可 |
| S3 | 不冷却 slot；模型暂停到 `Retry-After`（缺省 60s） | 时间到自动恢复 |
| S4 | 15s 起，翻倍至 120s 封顶 | TTL 到期 |
| S2 | 无冷却 | —— |

#### 2.2.7 熔断（必须有，否则会静默封空池）

三类熔断，任一命中即**停止自动处置 + 告警**：

| 熔断 | 阈值（建议） | 含义 |
|---|---|---|
| S1 批量封禁 | 单轮封禁数 > 池规模 30% | 几乎必然是把 S2 误判成 S1 |
| S2 高频 | 10min 内 S2 命中率 > 50% | 你自己的客户端协议坏了，别踢 IP，去修代码 |
| S3 全池 | 同一轮内 ≥3 个不同 exit_ip 报 S3 | 免费额度已大面积耗尽；按 slot 冷却并快速返回 429 |

S3 全池那条用于区分“单个出口耗尽”和“整批出口都没额度”，不要因此把 slot 标成 IP 滥用。

#### 2.2.8 与 opencode2api 的职责边界

如果业务就是 opencode2api，判定位置会很尴尬：**正向代理只看得到 `CONNECT opencode.ai:443`，TLS 之后的状态码和响应体全看不到**，所以池子自己**无法**拿到 S1~S4。

| 关注点 | 谁负责 |
|---|---|
| 真实响应体 / 状态码 | **opencode2api**（它看得见明文） |
| 出口 IP 探测 / 去重 / 静态动态分类 / 出口级限速 / 持久化 | **你的池子** |
| slot 级封禁落地 | 两条路（选一）：见下 |

**路线 A（不改 opencode2api，推荐先跑）**：同时开 N 个 listener 端口，让每个端口=一个 slot，然后在 opencode2api 里配 **N 个静态代理条目**（`http://127.0.0.1:30000` … `:30019`）

- ✅ 它的 `MarkFailure`（`pool.go`）会把 401/403/429/5xx 的冷却**精确落到某个 slot**，与池子的 slot 语义天然对齐
- ✅ 它自带指数退避 + 8× 封顶 + `Retry-After` 尊重，正是 §2.2.6 想要的"轻惩罚、可自愈"
- ❌ 它**不区分 S1/S2/S3**（403 一律当代理故障冷却）→ 协议错也会冷却 slot，但 15s 起步、自愈，后果可接受
- ❌ 增删条目需调 `/api/config/reload`

**路线 B（若需精确归因）**：由池子自己起一个 OpenAI 兼容反代，把 opencode2api 的 `upstream.zen` 指向它，池子即可看到明文响应并执行 §2.2 全流程。代价是要自己实现协议透传/流式转发。

> 无论哪条路，**不要用 `#pool` 标记**：`#pool` 条目在 `pool.go` 里**永不冷却、永不判健康**，你的封禁信号会全部丢失，等于白做这套归因。

#### 2.2.9 上线纪律

1. **影子模式先跑 3~7 天**：只记录命中与判定，不实际踢 slot。
2. 统计三个数字：S1 命中率、S1 误判率（人工抽样）、**封印后复探回池比例**。
3. 若"复探回池比例"很低（大部分被标记的 IP 再也回不来），说明单轮订阅的可用出口在持续减少——这时候的正确做法是**缩短订阅刷新周期**，而不是继续加大封禁力度。

---

## 3. 缺失的模块（你的图里没有）

### 3.1 出口级限速（单站点场景下最高性价比的缺失项）

单站点时，**触发封禁的第一大原因往往不是"IP 本身脏"，而是"单个出口 IP 打太猛"**。目标站的风控几乎都是按 IP 计频率/并发。所以：

- 每个 slot 配 **QPS 上限 + 并发上限**（网关侧令牌桶，或 mihomo listener 层的连接数限制）
- 全局总 QPS 上限（保护目标站，也保护你自己的池）
- 超限时**排队而不是换 IP**（换 IP 换不出频率额度，只会把多个 IP 一起打脏）

这一层加上之后，很多"封禁"根本不会发生，比事后 ban/retry 便宜得多。

### 3.2 持久化（SQLite）

IP 信誉是**慢变量**（一个 IP 被该站拉黑后通常小时/天级才恢复）。内存池重启即失忆，等于白跑。落盘：`exit_ip / score / success_rate / ban_until / last_seen / rtt_ema / country / asn`。启动时加载，过期丢弃。

### 3.3 池下限与饥饿处理

必须显式定义"池空了怎么办"：

- `pool_min_size` 阈值 → 触发**加急重探**（只测未测/过期的候选节点）
- 仍不足 → 降级策略三选一（业务可配）：① 阻塞等待 ② 放行但标记"未隔离出口" ③ 直接 503 + 明确错误码

### 3.4 观测面

`GET /status`（每 slot：ip / country / rtt / score / inflight / qps / state）、`GET /metrics`（Prometheus）、环形日志（**trace_id → slot_id → exit_ip** 的映射，否则事后无法归因）。

---

## 4. 逐模块点评

### 4.1 模块 1：订阅拉取与解析器

方向正确，补四点：

1. **双格式解析**：机场订阅可能返回 base64 链接列表，也可能返回 clash YAML（看 `content-type` / `profile-title`）。**优先信任 YAML**（含 `tls/sni/alpn/udp/plugin` 真实参数）。
2. **字段静默丢失**：`ss://` URI 常缺 `udp`、`plugin`(obfs/v2ray-plugin)、`alpn`。从 URI 转 config 会降级节点 → 保留原始参数 + 转换后做完整性校验。
3. **幂等 diff**：算 `added/removed/changed`，而非全量重建。`removed` 的节点要**先从分配表摘掉 → 等在途排空（带超时）→ 再删 slot**。
4. **订阅 URL 含鉴权 token**：不进日志、不进异常栈、不进导出配置。拉取加 jitter + 失败退避。

### 4.2 模块 2：出口探测与测速引擎（风险最高）

#### (a) ip-api.com 的配额是硬约束

官方：**普通端点 45 req/min、batch 15 req/min**，超限 `429`，**持续超限永久封禁调用方 IP**；响应头 `X-Rl`（剩余次数）、`X-Ttl`（窗口重置秒数）；**免费版无 HTTPS**。

300 节点逐查 ≈ 6.7 分钟。因此必须**两阶段漏斗**：

```
Stage 1  连通性 + RTT（免费、无限流）
  GET /proxies/{node}/delay?url=<靶点>&timeout=3000
  对全部 N 个节点跑一轮，只留 delay < 阈值的（通常砍掉 60~85%）
  ⚠ 必须并发（实测 361 节点：串行 809s vs 并发16 仅 59s）；并发别开 >32

> **配额分工（重要）**：纯 exit_ip 探测**不要用 ip-api**，改用无配额服务
> （`icanhazip.com` / `api.ipify.org`，实测可用）。ip-api 的 45/min 额度全部留给
> **geo / ASN / is_hosting** 这类只有它能给的信息，且按 IP 缓存 1~7 天。
> 这样即使 361 个节点全查 exit_ip，ip-api 也只被调用"不同 IP 数"次（实测约 20~40 次）。

Stage 2  出口识别（受配额保护，仅对存活者）
  全局令牌桶 ≤40/min（留安全边界，别贴 45 跑）
  读 X-Rl/X-Ttl 自适应节流；收到 429 → 立即停 + 等 X-Ttl 归零，绝不重试打爆
  exit_ip → geo 缓存（TTL 1~7 天）：机场换皮常见，新节点落在已知 IP 上则零配额消耗
```

#### (b) RTT 靶点：单站点直接选目标站

- 多站点时才需要中立的 `generate_204`；**单站点直接用该站的一个轻量稳定页做靶点**，测出来的延迟就是业务真实体验，区分度更好。
- 5 次取中位数建立 `rtt_ema`；失败记 ∞，不要丢弃样本。
- **"同 exit_ip 只留 RTT 最低节点"要修正**：保留最低延迟的主节点 + **1 个次优作 failover**；且优先保留 `udp: true` 的那个（未来 QUIC/UDP 业务）。

#### (c) "本地临时通道"落地

把订阅渲染成独立的 `probe.yaml`（只含节点 + 一个 urltest 组 + 外部控制端口），**与业务 `config.yaml` 完全隔离**，探测用 `GET /proxies/{node}/delay`——无需热重载、无需开 N 个端口，天然规避 §1 的竞态。探测完销毁进程。

> ⚠️ **P0-5**：`delay` API 走内核出口，不受本机 `HTTP_PROXY` 影响；但你的 `ip-api` HTTP 客户端**会**被劫持（你当前环境就是 `HTTP_PROXY=http://127.0.0.1:7897`）。必须显式禁用它，否则 `exit_ip` 全是 7897 那台代理的 IP，**模块静默全错**。

### 4.3 模块 3：ProxyPoolManager

- ✅ "按 exit_ip 分组去重" 正确，机场普遍 30%+ 节点共享出口 IP。
- ⚠️ key 用 `(ip_version, ip)`，不要裸 `exit_ip`（双栈会得到两个 key；`127.x`/`::1`/异常返回要防御）。
- ⚠️ 准入维度不止延迟：`is_hosting`（机房 vs 住宅，单站点风控对此极敏感）、国家白名单（该站可能限地区）、ASN（同 ISP 段常被连坐规则误伤）。
- ⚠️ config 用**模板 + diff 渲染**，校验通过才热重载。
- ⚠️ slot 状态机：

```
CANDIDATE ──探测通过──► READY ──分配──► ACTIVE ⇄ DEGRADED
   │                      ▲                │
   └──探测失败──► RETIRED  └── 到期复探 ◄───┴──封禁──► BANNED(until)
```

### 4.4 热重载：实测已不构成问题

实测（§0.5）：同配置 reload 24ms；**listener 全量重排 28ms 新端口就绪**；端口不可连窗口 0ms；在途请求 0 失败。

所以**不需要**双实例滚动、槽位预留、分批轮换。只保留三个低成本保险：

1. **reload 失败自动回滚**：保留最近 N 版 config，`PUT /configs` 失败则立即回滚并告警
2. **reload 后回读校验**：`GET /proxies` 确认每个 slot 的绑定生效 + 端口可连
3. **debounce 5~10s**（仅防抖动风暴，不需要 30~60s）

> ⚠️ 实测踩到的坑：**配置里出现重名节点会导致 reload 静默失败**（mihomo 拒绝整份配置，旧配置继续生效，端口看似还在但其实没更新）。必须做节点名唯一性校验，否则你会以为重载成功、其实池子根本没变。

### 4.5 模块 4：业务网关

- ✅ 全设计最好的部分：统一入口 + 响应旁路判定 + 自动换 IP 重试，抽象干净。
- ⚠️ **重试语义**：**只对幂等请求自动重试**（GET/HEAD，或带 `Idempotency-Key`）。POST 盲目重试 = 重复提交/重复扣费，AI Agent 场景尤其危险。
- ⚠️ **流式响应**：SSE / chunked / LLM 流式**不能全量缓冲**。风控判定看**首块 + header**，边转发边判；**流一旦开始转发就不能重试**（只能向上报错让业务重发）。这条要写进契约。
- ⚠️ **超时分层**：连接 / 首字节 / 总超时三级独立。"首字节前失败可换 IP 重试，之后不重试"。
- ⚠️ **会话亲和**：`session_key`（如 `account_id`）→ slot 的租约表（TTL 5~30min，在途并发 ≤1~2）。单站点下这更重要：同账号在多个出口 IP 间横跳，会触发"账号 IP 漂移"风控，**比单 IP 封禁更狠**。
- ⚠️ 安全：监听 `127.0.0.1` + **本地鉴权**（否则本机其他进程会白嫖你的池）；**永不监听 0.0.0.0**（mihomo 文档明确警告无 TLS 的 HTTP/SOCKS 入站不可暴露公网）。

---

## 5. 数据模型（单站点版）

```python
@dataclass
class Node:                    # 订阅解析产物，不可变
    id: str                    # hash(server:port:type:password)，跨周期稳定
    name: str                  # 展示名，机场会改名 → 不可作 key
    server: str; port: int; type: str
    params: dict               # tls/sni/alpn/udp/plugin…（原始参数，别丢）

@dataclass
class ExitIP:                  # 探测产物，按 IP 全局复用
    ip: str; ip_version: int
    country: str; asn: str; isp: str
    is_hosting: bool
    geo_cached_until: float

@dataclass
class PoolMember:              # 一个候选出口 = (node, exit_ip)
    node_id: str; exit_ip: ExitIP
    exit_mode: ExitMode        # ★ 静态/动态（实测必须区分）
    rtt_ms: float; rtt_ema: float; success_rate: float
    supports_udp: bool
    state: SlotState           # CANDIDATE/READY/ACTIVE/DEGRADED/BANNED/RETIRED

@dataclass
class EgressSlot:              # ★ 核心抽象：网关唯一接触面
    slot_id: str               # slot-00
    port: int                  # 30000
    member_key: str            # → PoolMember
    inflight: int
    qps_bucket: TokenBucket    # ★ 出口级限速

class ProxyPoolManager:
    def pick_slot(self, session_key: str | None) -> EgressSlot: ...
    def report(self, slot_id: str, outcome: Outcome) -> None: ...   # 更新 score/success_rate
    def ban_slot(self, slot_id: str, ttl: float, reason: str) -> None: ...  # ★ 主封禁入口
    def ban_exit_ip(self, ip: str, ttl: float, reason: str) -> None: ...    # 仅静态出口传播
    def reconcile(self) -> list[ConfigOp]: ...                      # config diff → 重载器


# ---- §2.2 风控信号规范的可实现形式 --------------------------------

class Signal(Enum):
    S1_IP_BANNED   = "s1"   # FreeTierError + 网络措辞
    S2_PROTOCOL    = "s2"   # FreeTierError + 其他措辞
    S3_QUOTA       = "s3"   # FreeUsageLimitError / quota 标记 / 429
    S4_TRANSPORT   = "s4"   # 5xx / 超时
    S5_UNKNOWN     = "s5"   # 其余 4xx → 消歧
    OK             = "ok"

@dataclass
class Verdict:
    signal: Signal
    http_status: int
    retry_after: float | None
    matched: str            # 命中的匹配串，便于事后审计
    error_type: str         # FreeTierError / FreeUsageLimitError / ...

def classify(status: int, headers: Mapping[str, str], body: str) -> Verdict:
    """按 §2.2.1 分类。纯函数，可单独写单测。"""
    ...

def apply(pool: ProxyPoolManager, slot: EgressSlot,
          v: Verdict, mode: ExitMode) -> Action:
    """按 §2.2.4 处置矩阵执行。返回 KICK / SHORT_COOL / QUOTA_COOL / NONE。"""
```

> `EgressSlot` 这层的价值：网关只依赖 slot 语义，§1 的 B/C 两种实现可随时替换，业务判定逻辑不用改。

---

## 6. 修订后的架构图（单站点）

```
                    ┌────────── 持久化 (SQLite) ──────────┐
                    │ exit_ip / score / ban_until / rtt    │
                    └──────▲───────────────────┬──────────┘
                           │ 慢变量落盘         │ 启动加载
[订阅URL ×N] ─定时+jitter+退避─┐                ▼
                             ▼   ┌────────────────────────────┐
                  ┌──────────────┐│ 3b. 池治理                  │
                  │1. 订阅解析器  ││  准入: 国家/机房/UDP/延迟     │
                  │ base64/YAML  ├┤  状态机 + 复活 + 饥饿处理    │
                  │ diff: +/-/chg││  封禁熔断(超 X% 停止)         │
                  └──────┬───────┘│  ★ 出口级限速 (per-slot QPS) │
                         │        └──────────────▲─────────────┘
              probe.yaml（隔离进程，无热重载）      │ report(outcome)
                         ▼                       │
        ┌──────────────────────────────┐         │
        │2. 两阶段探测引擎               │         │
        │ S1 /proxies/{node}/delay 全筛  │         │
        │    (靶点 = 目标站轻量页)        │         │
        │ S2 ip-api ≤40/min 令牌桶        │         │
        │    X-Rl/X-Ttl 自适应 + 429 冷却 │         │
        │    geo 缓存 + trust_env=False ⚠ │         │
        │    同 exit_ip: 留主 + 1 备用    │         │
        └──────────┬───────────────────┘         │
                   ▼                             │
        ┌──────────────────────────────┐         │
        │3a. ProxyPoolManager          │─────────┘
        │  exit_ip 去重 (ip_version,ip) │
        └──────┬───────────────┬───────┘
               │ config diff   │ slot 表（端口↔节点）
               ▼               ▼
   ┌────────────────┐  ┌─────────────────────────────┐
   │4b. 重载器        │  │4. 业务网关 127.0.0.1:8080+token│
   │ debounce 30~60s │  │ slot 分配器 + 会话租约          │
   │ 校验→reload→回读  │  │ 响应 tee（流式只看首块+header）  │
   │ 失败自动回滚      │  │ 风控信号 S1/S2/S3/S4 (§2.2)     │
   └────────┬────────┘  │   S1→踢slot S3→换模型(不踢)     │
            ▼           │ 仅幂等请求自动重试               │
   ┌────────────────┐   └──────────▲──────────────────┘
   │ mihomo 核心      │              │
   │ listeners[]:    │      [爬虫 / AI Agent]
   │  slot-00:30000 ─┼─proxy─► JP-01
   │  slot-01:30001 ─┼─proxy─► US-07
   │  ...（端口=出口IP）│
   └────────────────┘
                 GET /status, /metrics ◄── 观测面
```

---

## 7. 实施顺序（按验证价值排序）

### 当前实现状态（2026-10-21）

已实现：
- `zenpool/store.py`：SQLite 成员状态、ban/cooldown、model pause、success_count/last_success、事件日志、稳定 slot 端口
- `zenpool/pool.py`：已验证优先 + 延迟排序、静态出口去重/备用、动态出口限量、mihomo listener reconcile 与 proxyfile 原子更新、S1/S2/S3/S4/S5 处置、可配置封禁熔断
- `zenpool/gateway.py`：localhost HTTP forward proxy，Basic Auth 中 `slot-<port>` 固定到一个 slot；并发和 QPS 限制
- `scripts/pool_service.py`：订阅拉取、初始建池、每日 09:00/15:00 本地时区重探、`/status` 和认证 `/report`、`--max-ban-fraction` / `--min-slots-for-bans`
- `scripts/dev/smoke_pool.py`：本机 sink + mihomo + 池代理 gateway 进程级 smoke test
- `historical OpenCode policy (removed)`：OpenCode 专用 S1–S5 分类（仅旧 `/report` 兼容用，核心不依赖）

当前 HK 运行策略：`--max-ban-fraction 1.0 --min-slots-for-bans 1`，即确认 S1 后直接踢出，只保留“活跃≤1”和“共享 IP 覆盖全部活跃 slot”两个防清空保护。成功响应会回报 `status=200`，slot 标记 `verified`，选择与网关游标都优先已验证出口。静态出口共享 `exit_ip` 仍会连坐封禁，可能连带封掉同 IP 上已验证的兄弟 slot。

**仍待真实业务验证的边界**：HTTPS 正向代理无法读取目标 TLS 内的错误体，因此 OpenCode 由它自己的网关读取响应并回报。消费方可以选择直接传 `action`（推荐），也可以走旧 `/report` 让 `historical OpenCode policy (removed)` 分类。真实目标的错误措辞及 S1–S5 对应效果需真实请求验证。

运行方式见 `README.md`。验证：`python -m unittest discover -s tests -t .`；进程级代理 smoke：`python scripts/dev/smoke_pool.py`。

### Stage1 判据的实际行为（已核对 mihomo 源码并实测）

`/proxies/{name}/delay` 在 `adapter/adapter.go` 的 `Proxy.URLTest` 里执行：经节点建隧道 → 到靶点完成 **TLS 握手并校验证书** → 发 **HEAD** 请求 → 拿到响应头即结束。所以它验证的是“能完整走通一次 HTTPS 请求”，**不是 ping、不是带宽、不代表目标站可用**。

**坑**：`expected` 参数不传时 `expectedStatus == nil`，**任何状态码都算成功**（包括 403）。本项目已默认传 `200-399`。但实测（`scripts/check_stage1_criteria.py`）表明：判据差异被节点抖动淹没（同批 354 节点四次运行分别 45/45/39/51），因此**不能声称修正提升了通过数**；只有 3 个节点是“宽松通过、严格从未通过”的真实非 204 候选。

**由此得出一条设计约束**：单轮探测不稳定（±13%），池子必须周期重探，不能把一次快照当权威名单。

### 探测引擎实现更新（以此段及 README 为准）

已实现 `scripts/dev/probe_run.py`，使用本地 `subs/` 的 Clash YAML；依赖见 `requirements.txt`。
Stage1 默认请求 HTTPS 轻量靶点，Stage2 使用 HTTPS IP 回显服务。公共服务仍有使用限制，并非“无限流”；ip-api 不再充当出口探测兜底，地理查询可通过 `--skip-geo` 跳过。

先完成各节点多次新连接采样，再按静态 IP 去重；不能首轮去重后才判断动态，否则会提前丢掉动态节点。只有一个有效样本保留 UNKNOWN，不能猜成动态。`static` 仅表示本轮采样一致；动态 IP 也不保证业务请求安全或可用。

网络探测只决定候选和延迟；`business_verified` 现在由真实业务 2xx 驱动（至少一个活跃 slot 有成功记录）。首页、robots.txt 或 IP 回显正常仍不能作为 S1 封禁已解除的证据。

前文的试验统计需按证据范围理解：6 节点的小样本耗时外推不是全量实测；reload 未观察到短请求失败不能证明长连接和 SSE 安全；Q6 的 6 次 IP 不符中包含动态出口自然变化，因此不能全算切组竞态。S3 的额度归属已在 2026-10-23 用本机、HK 和 10 个代理实测：429 按出口 IP 生效，同一 IP 换模型仍然 429；因此当前改成 slot 级冷却，不再按模型拆分。

HTTPS 明文响应反馈已由消费方网关接入：它读取上游状态码、body 和实际 `slot-<port>` 后异步回报池控制面。池子按 `action` 执行，或在旧 `/report` 下按 `historical OpenCode policy (removed)` 分类；回报失败不影响业务请求。


### 第 1 步：已完成 ✅（实测结论见 §0.5）

结论：**方案 B 通过，方案 A 排除，动态出口需单独处理**。
产出：`scripts/dev/step1_bind_test.py`、`scripts/dev/step1b_stability_race.py`。

### 下一步

2. **探测引擎**：Stage1 并发 `/delay` + Stage2 exit_ip（无配额服务）+ ip-api 只查 geo。
   → 产出"这个订阅到底有多少个独立出口、静态/动态各多少"。
3. **PoolManager + slot 表**（含 exit_mode 分类去重 + 静态/动态双规则）+ 重载回滚。
4. **网关 + 风控信号规范（§2.2）+ 出口级限速**。先跑**影子模式**（只记录不封禁）几天，量出误封率再开自动封禁。
5. **持久化 + 观测 + 熔断**，最后做并发压测调优。

> 第 4 步的影子模式不要跳过。自动封禁类系统的默认失败模式是**静默把池子封空**，而表面看起来一切正常（只是超时变多）。

---

## 8. 主要事实来源

- mihomo 入站与 `listeners`（每入站可独立配 `rule`/`proxy`，`proxy` 非空则流量直送指定 outbound 或策略组）：https://wiki.metacubex.one/en/config/inbound/ 、https://wiki.metacubex.one/en/config/inbound/listeners/
- mihomo RESTful API：`PUT /proxies/{group_name}`（选节点，**全局状态**）、`GET /proxies/{name}/delay?url=&timeout=`（单节点测延迟）、`PUT /configs`（重载）：https://github.com/MetaCubeX/Meta-Docs/blob/main/docs/api/index.md
- ip-api.com 限流：**普通端点 45 req/min、batch 15 req/min，超限 429，持续超限永久封禁调用方 IP**；`X-Rl`/`X-Ttl` 响应头；**免费版无 HTTPS**：https://ip-api.com/docs/unban 、https://www.ip-api.com/docs/api:xml
- 上游信号与集成边界（已本地核对源码，仓库副本在 `refs/opencode2api`）：
  - `403 FreeTierError` 的多种闸门含义：`internal/gateway/upstream.go:464,481,922,1290`、`internal/protocol/request.go:178,186,200`
  - quota 标记串：`internal/gateway/rotation.go:60`（`quotaError()`）
  - 共享匿名凭据：`internal/gateway/gateway.go:39`
  - 代理健康/冷却/`#pool` 语义：`internal/gateway/pool.go`（`MarkFailure`、`CheckHealth`、`anonymousCursor.Next`）
  - 健康检查靶点（响应体含 `ip=` 但被丢弃）：`internal/gateway/refresh.go:15`、`pool.go:396`
  - 监听端口与路由：`cmd/opencode2api/main.go:62,70`、`internal/gateway/gateway.go:134-139`
