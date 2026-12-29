# `the-dealer` — 单机多 Agent 协作与跨机/跨团队实时 Agent 协作网络架构与模块契约设计

> [!IMPORTANT]
> - **项目名称**：`the-dealer`（CLI：`dealer`，后台守护进程：`dealerd`）
> - **核心隐喻与工程模块对齐**：对外品牌采用 *"The Dealer — Deal the right task to the right agent, across any machine"*；内部工程模块严格采用清晰直观的工程命名：**`kernel` / `transport` / `node` / `emitter` / `router` / `gate` / `dispatcher`**。
> - **核心设计准则**：
>   1. **Everything is a Plugin（无特权内核）**：参考 DeepSeek Harness (`Cordis`)，核心能力全部表现为挂载在 `Context` 上的标准 `Service` 与 `Typed Events`，通过 `Profile + Patch` 声明式组装，支持热插拔（HMR）。
>   2. **单一真源（Single Source of Truth）**：节点身份、能力名片（`NodeCard`）、门禁策略、投递租约水位（`Watermark / Revision`）各自由唯一模块拥有，不跨层复制状态。
>   3. **信令与大数据流分离**：控制信封与实时协作消息走低延迟 QUIC Stream / Gossip 树；日志包、截图、音视频、Git Patch 走 `iroh-blobs`（BLAKE3 哈希树内容寻址流），零中心服务器支持千节点级低延迟分发。

---

## 零、 使用层级：Local First，P2P 渐进扩展

`the-dealer` 的第一使用形态是**单机多 Agent / 多工作区自动协作与派发中枢**：一名开发者即可在同一台机器上协调多个专用 Agent 工作区（dev/prod 告警波次、反馈与低质会话认领、prod-release 交接、隔离 Orca 子工作区任务）。当团队挂载加密协作网络后，同一套内核与插件契约再渐进扩展为**跨机器设备互联、跨团队成员 P2P 协作网络**。

### 为什么是 Local First？

绝大多数多 Agent 协作首先发生在同一台开发机上：多个 Orca 工作区、不同 Agent CLI、各类告警/反馈触发源共享同一个开发者与同一份本地代码。若这一层必须依赖网络挂载、口令分发、Peer 发现与远端可达性，单机任务会被无谓地拖入分布式复杂度。`the-dealer` 因此把单机回环作为第一等能力，同时保留与跨机协作完全相同的信封签名、门禁、幂等、波次聚合与执行器链路，避免形成第二套派发栈。

### 第一步 — 单机多 Agent 协作（本地优先，零网络配置）

- 运行 `dealer node up` 启动本机节点；无需 `dealer network mount`、`networkId`、`passphrase` 或任何外部 Peer。
- 将消息发往 `member:<self>`、`skill:<local-skill>` 或本机 `ed25519:<nodeId>`。`transport` 在目标为本机且网络未挂载时，直接在进程内把帧交给同一 `transport/inbound` 处理器；已挂载时则复用本地 endpoint。
- `node.resolveTarget` 对身份选择器优先匹配本机，`skill:` 优先匹配远端。`router` 将本机名片作为合法候选，`gate` 对本机签名身份及 `gate-dnd.json` 中持久化的可信发送方放行 `approval_required`（`dnd` 仍入队，`closed` 仍拒收，自定义门禁规则优先执行）。
- 项目清单中的 `defaultNetworkId` 只是其触发源在本机发送时使用的稳定作用域名称，不代表必须进行网络挂载。

### 第二步 — 跨机器 / 跨团队成员 P2P 协作（`networkId + passphrase`）

- 团队成员约定 `networkId` 与共享口令 `passphrase` 并执行 `dealer network mount`；`transport` 通过 HKDF-SHA256 派生 `swarmTopicId` 与 AEAD 帧密钥，完成加密发现、准入与网络隔离。
- 签名 `NodeCard`、多维选择器、三级路由、四态门禁、CAS 去重、波次聚合与全部执行器无需改动，即可在加密协作网络内工作。
- 跨机 P2P 是同一内核的渐进扩展，而不是另一套协议或第二真源。

```bash
# 第一步：单机多 Agent 协作（零网络配置）
./bin/dealer.js node up --profile personal-dev --member ben.xu --name mbp --skills agent-runtime --json
./bin/dealer.js send --network local --to member:ben.xu --topic collab.request.v1 --body '{"summary":"Run the local quality sweep"}' --json

# 第二步：跨机器 / 跨团队 P2P 扩展
./bin/dealer.js network mount sensebeing --passphrase "team-shared-secret" --member ben.xu --node mbp-main --json
./bin/dealer.js send --network sensebeing --to member:oliver --topic collab.request.v1 --body '{"summary":"Review the release"}' --json
```

---

## 一、 整体架构拓扑与数据流闭环

```mermaid
flowchart TB
    subgraph OutboundNode["发送端节点 (Sender Node)"]
        direction TB
        Src["Source Plugins<br/>(Agent CLI / MCP / Lark / Feedback / Webhook)"]
        Emit["ctx.emitter<br/>(构建标准信封 + 挂载 Blob 附件哈希)"]
        Route["ctx.router (Waterfall)<br/>1. Explicit ID 直指<br/>2. Capability Tag 匹配<br/>3. AI Judge Plugin (AGY/Claude/Codex/LLM)"]
        Src --> Emit --> Route
    end

    subgraph IrohMesh["ctx.transport (Iroh P2P Mesh Layer)"]
        direction LR
        Gossip["iroh-gossip (HyParView + PlumTree)<br/>1. NodeCard 自发现与状态广播<br/>2. Topic 频道千节点毫秒级广播"]
        Quic["iroh-net (QUIC 0-RTT/1-RTT)<br/>mDNS 局域网直连 + 跨网 NAT 穿透<br/>定向单播 (Unicast) / 批量多播 (Multicast)"]
        Blobs["iroh-blobs (BLAKE3 Content-Addressed)<br/>多媒体 / 截图 / DebugLog / Git Patch<br/>按需分块流式拉取"]
    end

    subgraph InboundNode["接收端节点 (Receiver Node)"]
        direction TB
        NodeSvc["ctx.node<br/>(Ed25519 身份验签 + Peer 名片簿)"]
        Gate["ctx.gate (Bail 短路门禁)<br/>open | approval_required (Knock) | dnd | closed"]
        Disp["ctx.dispatcher (入站调度与执行管道)"]
        
        subgraph DispPipeline["Dispatcher Plugins"]
            direction TB
            Pol["Policy / Mailbox Plugins<br/>- dedup-cas (代次水位防重)<br/>- MailboxStore + WakeupRedriveService (持久化波次、Idle Gate、单行指针、会话轮转)"]
            Exec["Executor Plugins<br/>- first-class: inbox; Desktop Apps claude-app/chatgpt-app/antigravity-app; Terminal CLIs claude-code/codex-cli/antigravity-cli; orca<br/>- mode: spawn / wave / fixed / inbox-only<br/>- legacy aliases: orca-spawn / orca-wave / agent-pty<br/>- executor-notify (桌面/飞书交互审批)"]
            Pol --> Exec
        end

        NodeSvc --> Gate --> Disp
    end

    Route == "签名 Envelope + Blob Ticket" ==> IrohMesh
    IrohMesh == "验证通过帧" ==> NodeSvc
    Disp -. "ACK / Receipt (Admitted -> Queued -> Dispatched -> Settled) / Reply" .-> IrohMesh
```

---

### 四层工程拓扑与组合根

依赖上限及精确模块边由 `.guard/config.json` 共同强制执行。即便层级允许，未列入模块 `dependencies` 的导入仍被拒绝；`guard topology audit --json` 对全仓检查未登记模块、缺失文档与过期依赖。

| Layer | Modules | Allowed dependency layers |
| --- | --- | --- |
| foundation | `core-types`, `process-lock`, `fs-atomic`, `subprocess`, `kernel`, `native/dealer-iroh-engine` | foundation |
| core | `transport`, `node`, `router`, `gate`, `dispatcher`, `emitter`, `mailbox` | foundation, core |
| plugin | `plugins-policy`, `plugins-router`, `plugins-source`, `plugins-executor`, `plugins-agent-host`, `plugins-orca`, `plugins-lark-notifier` | foundation, core, plugin |
| cli | `cli`, public export facade `packages/index.ts` | foundation, core, plugin, cli |

`HostPluginRegistry`（`packages/cli/registry.ts`）组合内置 executor/policy 工厂。它从宿主插件的 `AGENT_HOST_DESCRIPTORS` 派生命名宿主执行器和 setup 映射，调用 Orca 插件的绑定校验、mode/stream 适配、wake target 同步与 session pinning hooks。CLI 不再维护第二份 executor/policy 白名单。`toMailboxTopicBinding` 是默认 registry 的兼容入口，保留 payload-aware `agent-pty` 与显式 mode 优先级。

外部 project/user 插件通过 `ctx.services.dispatcher.registerExecutor/registerPolicy` 注册，和内置执行器共用同一活跃注册表与附件包装；可在 `executors`、`defaultExecutor`、`executorConfig`、`policies`、`topicBindings` 中引用。配置含外部来源或 executor overrides 时只预校验标识符，全部插件加载后逐一核对实际注册，未注册即拒绝启动。没有外部来源的独立配置仍拒绝未知名字。

`MailboxStore.enqueue` 在同一次写入中持久化信箱条目和该消息的入站线程归属，并返回以消息 ID 为键的 `envelopeMailboxes`。Runtime 通过 Dispatcher 的执行边界在选择执行器和下载附件前按信箱、网络和线程排队。独立执行器使用同一队列，持久入库后释放。对未指定具体语义目标或显式执行器的消息，信箱在同一写锁内复查线程归属。已有线程归属优先，重定向时保留其唤醒配置。Runtime 为策略排队和无信箱执行记录可查询的历史，这些记录带有 `mailboxCommitted: false`，寻址时跳过。旧版本未标记的入站记录以匹配的持久信箱条目恢复归属。若来源是轮换信箱，且旧目标使用相同的非被动驱动且不轮换，则保留旧记录的会话绑定。确认唤醒后的 session pinning 只更新已提交的线程记录。

信箱执行器通过 `ExecutionReceipt.envelopeMailboxes` 返回实际入库地址，所有消息共用一个信箱时才返回单目标 `mailboxId`。Dispatcher 持久化结果后为每封已交付的信发布 `dispatcher/inbound`，包括此前由策略排队的消息。部分失败时保留已完成投递的回执，把尝试后失败的消息记为失败，并清除尚未尝试成员的账本记录以允许重试。策略在确认交付后失败时，Dispatcher 保留交付回执，发布 `dispatcher/error` 并保留最近一次诊断供查询。Runtime 也记录包含网络、发送节点和消息 ID 的诊断。

`TopicBindingConfig.metadata` 是唯一开放的非空字符串注解映射。顶层仅接受已声明字段及显式兼容的 `assignee`，未知字段被拒绝，注解不赋予核心 runtime 业务语义。`topicBindings` 支持唯一通用兜底键 `DEFAULT_TOPIC_BINDING_KEY`（`'*'`，其余含 `*` 的通配键被拒绝），按四级优先级匹配：`address.kind`（精确复合键）→ `${topic}:${baseStream}`（基础流复合键）→ `topic`（精确主题）→ `'*'`（仅在前三级于全部 project userPatch 与 `config.topicBindings` 均未命中时生效）。流模式或非 `spawn` 模式的 `'*'` 强制要求显式 `mailboxId` 或 `streamKey`（`setup binding-preset` / `apply-preset` 默认生成 `'*'` → `stream:inbox`），且 `'*'` 绝不劫持会话内控制帧（`isSessionControlEnvelope`：`reply`、`settle` 及带 `replyToId`/显式 `targetMailbox`/命中既有本地线程的 `question`）、显式 `targetMailbox`、已有线程 `sessionMailbox`、出站默认 `replyMailbox` 或无关编号槽位继承；全新无目标 `dealer ask`（`collab.question.v1`）按新入站线程走 `topicBindings`（含 `'*'` 兜底与 `maxConcurrency` 并发槽位池）。

执行组合根在生成接收端附件路径前，通过 `ExecutionContext.signedEnvelopes` 保留原始签名信封；执行器入库时将映射传给 `MailboxStore.enqueue`，账本独立保存执行投影 `envelope` 与可选原始 `signedEnvelope`。恢复确认直接认证 `signedEnvelope ?? envelope`，mailbox 不清理或重建执行投影以猜测签名内容，旧记录仍可直接验签。

`lark-mirror` 在插件内部创建 `LarkMailboxNotifier`，用 `ctx.provide('larkNotifier', ...)` 发布服务并用 `ctx.effect` 启停。Kernel unload/replacement 自动清理订阅、重试与宽限定时器。Runtime 注入默认投递通知策略（按当前主题绑定和 MailboxStore 的线程归属判断每条到达消息）、`isWakeInFlight` 在途判定以及宿主无关的 `resolveSessionLink` 回调（由 `resolveAgentHostSessionLink` 从接收端本地唤醒目标动态派生，支持就绪态内联附加与新建/轮转等待态在 `onWakeTarget` 提交后向对应线程补发单条幂等回复），并在 `WakeupRedriveService.onTransition` 发生 `fenced`/`unfenced` 转换时触发 `notifyWakeTargetChange()`。

## 二、 微内核与插件协议设计 (`@the-dealer/kernel`)

完全对齐 DeepSeek Harness (`Cordis`) 的五项核心原语，保证架构极简且具备无限扩展能力：

### 1. 插件协议契约 (`Plugin & Service Contract`)
每个模块或扩展插件都遵循统一的声明周期接口，通过 `inject` 声明依赖，通过 `ctx.effect()` 注册可逆副作用（卸载或配置热更新时自动清理定时器、监听器、子进程与网络连接）：

```typescript
export interface Plugin<C = unknown> {
  name: string;
  /** 显式声明依赖的服务名，内核按依赖拓扑自动等待并激活 */
  inject?: readonly (keyof Services)[];
  /** 插件挂载入口；返回清理函数或内部通过 ctx.effect() 注册可逆副作用 */
  apply(ctx: Context, config: C): void | (() => void | Promise<void>);
}

export interface Services {
  transport: TransportService;   // 底层 P2P 通信与 Blob 传输 (Iroh)
  node: NodeService;             // 本机身份、能力名片与全网 Peer 目录
  emitter: EmitterService;       // 节点内消息发送器与触发源管理
  router: RouterService;         // 发送目标判定器（显式 / 标签 / AI Judge）
  gate: GateService;             // 入站权限控制与敲门审批状态机
  dispatcher: DispatcherService; // 入站调度策略（水位/波次/空闲门禁）与执行器派发
}
```

### 2. 四种类型化事件派发模式 (`Typed Events`)
内核事件总线严格区分四类派发语义，杜绝隐式副作用：

| 事件名称 | 派发模式 | 触发时机与插件职责 |
| :--- | :--- | :--- |
| `node/peer-updated` | `emit`（只读广播） | 接受新节点名片或更高 revision 时触发 |
| `emitter/prepare` | `waterfall`（洋葱中间件） | 消息发出前依次执行：注入发送方身份 → 打包本地文件为 Blob Ticket → 调用 `router` 解析目标节点列表 |
| `gate/evaluate` | `bail`（短路裁决） | 收到入站消息时优先执行：按规则返回 `allow`、`queue_approval`（待确认）、`defer_dnd`（仅入队）或 `reject`；一旦非 `allow` 立即短路 |
| `dispatcher/route` | `serial`（有序派发） | 通过 `gate` 的消息先经 `PolicyPlugin`（CAS 去重），就绪后交由匹配的 `ExecutorPlugin` 落地执行并回传 `DeliveryReceipt`；非 `rejected` / `failed` 的放行结果统一触发 `dispatcher/inbound`，驱动信箱反向路由与持久化唤醒 |

### 3. `Profile + Bundle + Patch` 声明式配置
与 `dsh` 一致，节点运行时是一棵由 YAML 组装的插件树，保存在 `~/.dealer/profile.yaml`（并支持通过 Agent Skill 写入 `patch.yaml` 实时热更新）：
- **内置 Profile 模板**：
  - `personal-dev`（个人研发节点：开启 mDNS + Team Swarm、Orca Spawn/Wave 执行器、Claude/Codex/AGY 路由判断器、默认门禁为 `open`，可通过 `--gate approval_required` 开启入站审批）
  - `dedicated-worker`（专属自动化节点，如你的 `prod-release`、`alert-processor`、`ios-crash`：对团队认证成员 `open`，通过持久化 `MailboxStore` + `WakeupRedriveService` 实现波次恢复、权威空闲门禁与会话自动轮转）
  - `headless-relay`（纯命令行或服务器节点：无 GUI 依赖，使用 `agent-pty` 执行器）

---

### 通用进程工具与 Orca 适配边界

| 模块 | 唯一职责 | 非职责边界 |
| :--- | :--- | :--- |
| [`packages/subprocess/index.ts`](../packages/subprocess/index.ts) | 零内部依赖的 `CommandRequest` / `CommandRunner`、`CommandNotStartedError`、`runCommand`、`checkedCommand`、`findExecutable` 与 `singleLine` | 仅提供通用 OS 子进程、PATH 查找与单行文本工具；不依赖其他内部包，不决定业务执行策略 |
| [`packages/plugins-orca/index.ts`](../packages/plugins-orca/index.ts) | Orca 工作区/生命周期静止检查、原生排队唤醒投递（`sendOrcaOrchestrationWakeup`）、原生 Chat（`chat.ts`）与 Orca Bot（`bot.ts`：`targetBot` 权威解析、动态 Home Chat、`wave` 子 Chat 命名/自动关闭与延迟 `chat:<id>` 重开）、会话/Pane 绑定转换与退休来源、fresh/continuation 命令验证及受控投递 | 使用 `subprocess` 执行命令，不重新导出通用进程工具；非 Orca 调用方直接依赖 `subprocess`；`targetBot` 仅来自接收端配置，绝不读取远端 `payload.targetBot` |

`runCommand` 始终使用 `shell: false` 参数数组；确认进程未启动时抛出 `CommandNotStartedError`，非零退出仍拒绝并携带 `stdout`、`stderr`、`exitCode`。守护进程代码指纹递归覆盖 `packages/`，因此自动包含 `subprocess`。

## 三、 六大核心工程模块详细设计与接口契约

### 模块 1：`transport` — 基于 Iroh 的多网络挂载与 P2P 传输底座 (`@the-dealer/transport`)

职责：**负责「协作网络（`Network`）」的密码学派生与准入握手、同网络节点零配置自发现（mDNS + DHT/Gossip）、以及单播/多播/千节点广播与大文件 Blob 的点对点传输**。

#### 1. 核心设计：什么是 `Network`（协作网络 / 牌桌）？
遵循最简架构与唯一真源原则，**不再单独设立冗余的 `team` 字段——一个协作团队（或个人私域空间）在架构上就是一个 `Network`（牌桌）**，且**一个节点可以同时挂载到多个 `Network`**（如同时挂载个人网络 `ben-home` 与公司团队网络 `sensebeing`）。

团队成员只需约定两个要素即可将各自机器挂载到同一个网络：**`networkId`（网络名称，如 `sensebeing`）+ `passphrase`（团队共享口令/密钥）**。

底层通过 `HKDF-SHA256 / BLAKE3(networkId, passphrase)` 确定性派生出三把核心密钥，实现**无中央服务器的安全自发现与网络隔离**：
1. **`swarmTopicId`（32 字节 Gossip 与发现频道 ID）**：
   - **同局域网（mDNS）**：广播 `swarmTopicId` 的不可逆哈希指纹（外人无法嗅探出明文网络名 `sensebeing`），同一 Wi-Fi/内网下持有相同口令的队友机器在 100ms 内自动识别并直连。
   - **跨公网无中心会合（DHT / Pkarr Rendezvous）**：由口令派生出确定性的虚拟会合槽位（Rendezvous Keypair），挂载到该网络的节点将自己加密后的 `(nodeId, relayUrl, directAddrs)` 宣告至 DHT 会合点并通过 `iroh-gossip` 流行病树扩散——**即使异地办公、无中心服务器、不手工抄写对方公钥，只要对上 `networkId + passphrase`，就能在公网上自动找到同网络的所有队友节点！**
2. **`networkSealedKey`（32 字节 AEAD 对称加密与准入密钥）**：
   - 该网络内的所有 Gossip 广播（含 `NodeCard` 名片交换）与 QUIC 握手证明均使用 `networkSealedKey` 加密认证。**没有正确口令的外部节点不仅在网络上搜不到你们的牌桌，即使知道你的物理 `NodeId` 也无法向该网络注入任何伪造消息。**
3. **支持可选种子节点加速（Bootstrap Hint）**：
   - 虽然通过 `networkId + passphrase` 即可经 mDNS / DHT 自动聚拢，命令仍支持可选传入 `--bootstrap <peer_node_id>`（或导出 `dealer://sensebeing?secret=...&bootstrap=...` 一键邀请码）实现亚秒级冷启动入网。
4. **无 NAT 穿透时的密封中继（Self-hosted headless relay）**：
   - **连通模式**：同网段靠 UDP `239.255.42.99:45873` 组播与子网广播发现；装有 Tailscale 的机器经 `TAILSCALE_COMMANDS`（`tailscale`、`/Applications/Tailscale.app/Contents/MacOS/Tailscale`、`/opt/homebrew/bin/tailscale`、`/usr/local/bin/tailscale`）查询 `tailscale status`，把加密信标单播到每个在线节点的 UDP 45873 并走 `100.64.0.0/10` 直连；两者都不满足时，由一台常驻 `headless-relay` 节点充当种子。
   - **信标 Gossip 与对称直连观测**：`announce` 在通配监听且未锁定 `advertisedHost` 时自动刷新 `endpointAddr`（适配本机 DHCP 换 IP 或 Tailscale 上下线），把本机已收集的**密封**发现帧（`beacons`，按 `senderNodeId` 只保留最新有效帧及仅由真实直连到达签发的 `tailscaleUntil`/`lanUntil` 证明有效期，过期超过 30s 清理）随 `discovery` 探测（单次探测与隧道握手超时上限 `5000ms`）发给 `bootstrapPeers`，种子回送自己的帧与全部已知信标。节点据此学习对端 endpoint 以及 `relays`（哪个种子可以把帧送到该 peer）。`reachableEndpoint`、`registerPeerEndpoint` 与 `learnWithMeta` 共享基于 `localTailscaleIpv4()` 与直连观测证据的单一优先级：本机有 Tailscale 且存在有效 `tailscaleUntil` 时，`100.64/10` 优先于私网 LAN（防抖动；一旦对端断开 Tailscale 且 `tailscaleUntil` 过期或被清理，新鲜私网 LAN 信标或重签 LAN `NodeCard` 可平滑切回同网段 LAN 直连）；若同网段两机分处不同 Tailnet 且无有效 `tailscaleUntil` 证明（或本机无 Tailscale），直连 LAN 观测改写对端 Tailscale 宣告并通过 `lanUntil` 防止未证实 Tailscale 名片覆盖，实现无中继同网段直连（新版 Tailscale 优先节点与尚未升级的旧版无 Tailscale 同网段节点混跑时，配置了中继种子的网络走中继兜底，纯无中继同网段需对端执行 `dealer self-update` 升级至支持对称 LAN 改写的版本）；公网 IPv4 与 DNS 端点始终不受私网/Tailscale 改写且可替换两者，显式 `--advertised-host` 不再短路对端端点升级。当快路径中继先 Gossip 了低优先级端点，而慢到达的同代或更早未过期直连信标随后抵达时，`learnWithMeta` 仅升级主机并保留更新端点的端口、清除过时 `m.relays` 并发出 `transport/peer-reachable`（`via: direct`），同时不回退 `current.expires`。`receive()` 处理 `{ type: 'frame', frame }` 时绝不按 `socket.remoteAddress` 改写 `m.peers`（中继种子同样通过 `directFrame` 转发原始发送方帧，直连对端仅凭 `discovery` / `tunnel` 信标认证跳点）。入站探测携带的第三方 peer 帧按探测发送者的实际 endpoint 记为 `via: relay`，不会被误标为 direct；本机自己的帧一律跳过。`m.relays` 只记录**经由种子可达的第三方 peer**，绝不把种子自身映射到它的直连 endpoint；`relayCandidates` 也跳过等于目标自身 endpoint 的种子，因此稳态种子探测不会制造虚假的可达转换。
   - **常驻隧道**：每个挂载网络对每个种子保持一条 `tunnel` 长连接（`keepAlive(15s)`，无空闲超时），种子以 `peerNodeId -> 隧道` 登记。即使对端只宣告了不可直连的 NAT 地址，种子也能沿隧道把 `relay_deliver` 推回去，对端的 `relay_reply` 再沿原路返回。
   - **自身端点排除**：`bootstrapPeers` 中解析到本机监听端口的任意别名（本机 endpoint、`127.0.0.1`、任一网卡地址、Tailscale 地址）都由 `isSelfEndpoint` 静态过滤；无法静态识别的 hairpin 转发器（不同端口的反向代理）由线协议兜底：收到携带本机 `senderNodeId` 的密封 `relay`/`relay_send` 帧时回 `{ selfRelay: true, selfProof }`。`selfProof` 是对 `purpose + 请求 nonce` 的进程内 HMAC，且仅当该 nonce 正在本进程 in-flight 等待应答时才签发（发现与 relay 域分离），因此网络密钥持有者即使伪造本机 `senderNodeId` 也拿不到可重放的 proof；不在 in-flight 集合内的自环 relay 帧直接以 `Invalid relay sender` 拒绝。发送端验证通过后才 `recordSelfEndpoint` 并继续尝试下一个真实种子，绝不向自身建隧道或把自己的帧暂存进自己的 relay-spool；验证失败则是确定性 `LocalDeliveryError`，绝不静默转成离线暂存。发现应答的自环短路由同样要求对应域的 `selfProof`，任意 TCP 服务器仅凭回显本机 `senderNodeId` 无法拉黑真实种子。挂载时，快照与 journal 中 `senderNodeId === localNodeId || targetNodeId === localNodeId` 的历史条目直接丢弃并压缩进新快照。
   - **可达性与超时归因**：`transport.isPeerReachable(networkId, nodeId)` 以未过期的密封信标为唯一判据；半开僵尸 tunnel（对端合盖未发 FIN，信标已过期但 socket 尚未被 OS 回收）不构成存活证明，因此 `learnWithMeta` 在信标过期后收到新信标时总是发出 `transport/peer-reachable`，即使旧 tunnel 仍在表内。`learnWithMeta` 收到中继 Gossip（`effectiveViaSeed !== undefined`）时始终在 `m.relays` 保留经认证的中继候选（含未配置在 `bootstrapPeers` 中的入站发现中继，直连仍由 `exchange()` 优先尝试），直连新信标到来时清除过时 `m.relays`；而 `transport/peer-reachable` 严格仅在真实跃迁（`!hadFreshBeacon || priorEndpoint !== nextEndpoint`，即由暗变亮或已证实端点变更）时发出，携带 `via: direct | relay | tunnel`，与 `NodeCard.revision` 无关，因此睡眠唤醒/仅经种子 gossip 重连都能立即触发重驱，而稳态直连↔中继 Gossip 交替与多中继 seed 轮替保持静默；新 tunnel 建立时仍按 `via: tunnel` 发出一次。中继超时按信标证据归因：只有在目标仍有新鲜信标时，已建连但静默的 socket 才是 `DeliveryTimeoutError`（可能已执行）；目标无新鲜信标时一律是 `ETIMEDOUT` 连接失败。发送端遇到信标已过期的 inbound tunnel 时把该次尝试压缩到 `RELAY_CONNECT_TIMEOUT_MS` 内，快速淘汰僵尸 tunnel 并让后面的真实种子接手；转发进半开僵尸隧道的 `relay_deliver` 同样带自身 deadline，超时即销毁该隧道并落入暂存，绝不无限等待外层请求。
   - **盲转发与本机直签**：`exchange` 先直连；存在中继候选时直连按 `floor(remaining / (fallbacks + 1))` 切分预算（单次投递默认总预算由 `core-types` 的 `DEFAULT_DELIVERY_ATTEMPT_TIMEOUT_MS = 15000ms` 唯一真源定义，由 `emitter` 与 `OutboxRedriveService` 共用），TCP 三次握手建连阶段仍由 `writeOnConnect()` 独立限制在 `RELAY_CONNECT_TIMEOUT_MS`（`3500ms`）内快失败，建连后由绝对 `rpcTimer` 强制约束该切片总时长（不被逐字节慢滴响应重置以防饿死后续中继，同时健康的直连大附件拉取享有完整切片预算不被 `3500ms` 误杀）；`fetchBlobDirect`/`fetchBlobRelay`/`readBlobAt` 在读完元数据头后即撤销 `writeOnConnect` 定时并切到完整流式 `timeoutMs` 以支持大附件持续传输。失败后按用途选择线协议动词：普通实时转发发送 `relay`（与升级前的种子兼容），只有携带 `spoolIfOffline` 的暂存报价才发送 `relay_send`；`relayExchange` 拒绝非暂存请求收到的 `{ spooled: true }` 以及 `seedNodeId` 非法或 `spoolId` 与 `relaySpoolEntryId(frame, spoolKey)` 不符的暂存回执（`LocalDeliveryError`）；一旦已建连的直连或隧道写出字节后响应丢失（包括 `DeliveryTimeoutError`、`ECONNRESET` 与截断流，`targetWriteStarted` 已置位），后续 fallback 种子仅允许实时 `relay` 转发，不再携带 `spoolIfOffline: true`，连接类失败保留 `inDoubt` / `targetDeliveryTimeout` 且 `OfflinePeerSpooledError` 绝不擦除之，而确定性协议/安全错误（`LocalDeliveryError`）立即停止继续尝试后续种子并透传；`readSpoolBlobs` 附件准备计入当前切片与整次 `exchange` 绝对截止时间，超期直接终止而不再发起中继建连写入；种子同时接受 `relay` 与 `relay_send`。若 `relay` / `relay_send` 验签后命中 `target === localNodeId`（例如本机地址也在团队 `bootstrapPeers` 中），直接走本机收帧链返回签名回执而不报错；`relay_blob` 命中 `target === localNodeId` 且 spool 未命中时直接从本机 `blobs` 读回。转发给第三方时，种子只校验该信封确实属于已挂载网络的 AEAD 密钥（不解析业务载荷），按目标隧道或直连转发。附件拉取同理：`fetchBlobToPath` 对非本机目标依次尝试去重后的 `[peerEndpoint, ticketHost]` 直连候选（直连与中继 TCP 建连均受 `RELAY_CONNECT_TIMEOUT_MS` 限时），全部失败后再走隧道与 `relay_blob` 中继及 bootstrap 种子缓存，单次中继载荷上限 `MAX_FRAME - 4096`；接收端在调用执行器前的附件拉取失败均标记 `beforeExternalEffect: true`，释放 `dispatching` 围栏并返回 `handoff: 'unattempted'` 以支持安全重试。发送端是否附带附件不以“原始字节总和”估算，而是按实际序列化后的 relay 包（密封帧、JSON 键名、逐哈希 base64 膨胀与逗号）判断；一旦完整包会超过 `MAX_FRAME`，该次发送明确降级为 live-only（`complete:false`），绝不把部分附件塞进一个必然被 `packet()` 拒绝的帧。未升级种子收到 `relay_send` 会直接断开连接（客户端表现为 `Truncated stream`），因此该快速失败先由信标证据裁决：若目标仍有未过期信标且本次交换预算尚有余量，说明其在线（典型是 NAT 后的存活节点），发送端立即改用 `relay` 动词重试以完成实时投递；无新鲜信标时立即将失败交给本地 outbox。写入直连、隧道或中继后丢失应答（包括 reset、截断或超时）会留下 `inDoubtNodeIds`，因为消息可能已执行，或已存入中继但未确认。所有连接均在写入前失败，或中继通过进程内证明确认自环时，本轮不会留下存疑。
   - **离线暂存与自动排空**：`relay_send` 可携带 `spoolIfOffline`、调用方生成的稳定 `spoolKey` 与附件 BLAKE3 哈希。新第三方离线托管的准入与历史已签收托管的恢复/排空分离：运行时始终把 `spoolDir` 指向 `<stateDir>/relay-spool`（显式传入空串时省略），但仅 `headless-relay`（或显式配置了 `spoolDir` / `acceptRelaySpool: true`）默认开启 `acceptRelaySpool`，`personal-dev` 等非中继 profile 设为 `acceptRelaySpool: false`。因此，升级后的非中继节点会继续加载、排空既有快照/journal 并回答保留附件的 `relay_blob`，同时拒绝新的第三方离线托管请求让发送方继续尝试常驻中继或回落到本地 outbox；全新非中继节点在运行与停止后均不会创建 `relay-spool` 目录，历史托管全部排空后自动清理空快照与 journal。种子先对信封做 AEAD 成员校验（解封失败即拒绝），再逐个校验附件内容并按内容哈希写入**网络隔离**的附件目录；暂存条目只保存 `id`、密封帧与 `blobHashes` 元数据，不在 JSON 快照里重复 base64 正文。目标必须是 `ed25519:` NodeId 且不能是种子自身；条目以 `${senderNodeId}:${spoolKey}` 幂等，发送方不同者永远不能覆盖同一键，容量保护/淘汰始终按唯一的 `(targetNodeId, id)` 对判定，同一 `spoolKey` 跨目标不会互相豁免。总量同时计算**序列化后的密封帧字节**与附件字节，受每目标 256 条、每发送方 256 条、全局 1024 条与 32MiB、目标数 128 等边界约束，超限按最旧优先从违规的发送方/目标连同附件文件一起回收，加载快照时同样执行全部边界。运行时入队/排空只向 append-only journal 追加单条 `upsert`/`remove`/`drain` 记录，超过 32MiB 或启动/关闭时再合并为一次原子快照，避免每次入队同步重写整份 spool 阻塞种子。默认 TTL 7 天。目标重新建立隧道或刷新信标后，种子按序 `relay_deliver` 并在收到绑定 `requestNonce` 的回执后删除帧条目，但附件缓存保留到原 TTL，确保目标在回执之后才拉取附件、且原发送者已离线时仍可回答 `relay_blob`。`fetchBlobToPath` 在直连与目标中继都失败后还会回退到各挂载网络的 bootstrap 种子。
   - **离线收件人仍是成员校验后的暂存**：暂存不绕过网络隔离，种子只接受已挂载网络、且能被该网络 AEAD 密钥解封的信封；附件按内容哈希校验，任何不一致都会拒绝暂存而不是把损坏内容交给接收端。
   - **地址宣告**：`defaultAdvertisedHost()` 按唯一优先级自动选择宣告主机：显式 `--advertised-host <host>`（或 `DEALER_ADVERTISED_HOST`）→ 显式非通配 `listenHost` → 本机在线 Tailscale IPv4（`localTailscaleIpv4()`，`100.64.0.0/10`）→ 物理网卡私网 LAN（`en*/eth*/wlan*` RFC1918）→ 其余非 internal 非 `169.254/16` 非 `198.18-19/16` IPv4 → `'127.0.0.1'`。

```typescript
export interface NetworkMountConfig {
  networkId: string;             // 网络可读标识，如 "sensebeing" 或 "ben-home"
  passphrase: string;            // 团队约定的共享口令（本地派生密钥，绝不明文上链/外发）
  bootstrapPeers?: readonly string[]; // 可选种子节点 NodeId，加速跨公网冷启动会合
  admissionMode?: AdmissionMode; // 该网络专属的默认入站门禁（如个人网 "open"，团队网 "approval_required"）
  defaultForMember?: boolean;    // 可选：仅 true 时声明本节点为该成员在此网络的默认收件节点
  exposedSkills?: readonly string[];  // 可选：仅向该网络暴露本机的部分特定技能（不填则暴露全部）
}

export interface DerivedNetworkKeys {
  networkId: string;
  swarmTopicId: string;          // BLAKE3/HKDF 派生的 32B Gossip & mDNS 发现 Topic ID (hex)
  rendezvousPublicKey: string;   // 跨网 DHT 会合槽位公钥
  sealedKey: Uint8Array;         // 32B AEAD 帧加密与握手准入密钥
}

export interface BlobAttachment {
  name: string;                  // 文件名，如 "crash-report.jsonl.gz" 或 "api-contract.patch"
  mimeType: string;              // MIME 类型，支持 application/octet-stream, image/png, audio/* 等
  sizeBytes: number;
  blake3Hash: string;            // Iroh BLAKE3 内容寻址哈希
  ticket: string;                // Iroh BlobTicket，接收端凭此直接通过 QUIC P2P 分块拉取
}

export interface TransportService {
  readonly localNodeId: string;  // 本机 Ed25519 公钥编码 (NodeId)

  /** 挂载/卸载协作网络（支持单节点同时挂载多个 Network） */
  mountNetwork(config: NetworkMountConfig): Promise<MountedNetworkHandle>;
  unmountNetwork(networkId: string): Promise<void>;
  listMountedNetworks(): readonly string[];

  /** 1. 定向单播 (Unicast)：在指定 Network 域内通过 QUIC 双向流直接发送并等待回执 */
  sendUnicast(networkId: string, targetNodeId: string, frame: Uint8Array, opts?: { timeoutMs?: number }): Promise<Uint8Array>;

  /** 2. 批量多播 (Multicast)：并发复用到多个目标节点的 QUIC 连接池 */
  sendMulticast(networkId: string, targetNodeIds: readonly string[], frame: Uint8Array): Promise<Map<string, Result<Uint8Array>>>;

  /** 3. 网络内广播 (Broadcast)：基于 iroh-gossip (HyParView + PlumTree) O(log N) 流行病广播树 */
  broadcast(networkId: string, subTopic: string, frame: Uint8Array): Promise<void>;

  /** 4. 多媒体与大文件流 (iroh-blobs)：本地文件零拷贝挂载为内容寻址 Blob，接收端按需拉取 */
  shareFile(filePath: string): Promise<BlobAttachment>;
  fetchBlobToPath(ticket: string, destPath: string): Promise<void>;
}
```

---

### 模块 2：`node` — 节点身份、多网络挂载名片与全网目录 (`@the-dealer/node`)

职责：**管理本机节点身份（`Identity`）与能力描述（`NodeCard`），并按已挂载的 `Network` 维护各网络内活跃队友节点的实时目录（`PeerDirectory`）**。

```typescript
export interface SkillCapability {
  id: string;                    // 如 "ios-crash-triage", "prod-release", "agent-runtime-review"
  description: string;           // 供 AI Router Judge 阅读的自然语言能力边界描述
  tags?: readonly string[];      // 供确定性路由匹配的标签，如 ["ios", "swift", "dsym"]
  acceptedTypes?: readonly string[]; // 接收的消息类型，如 ["alert.crash", "collab.request"]
}

export interface NodeCard {
  nodeId: string;                // Ed25519 公钥 (唯一加密身份)
  networkId: string;             // 当前名片所属的协作网络 ID（如 "sensebeing"）
  revision: number;              // 单调递增名片版本号（防旧状态回退）
  identity: {
    member: string;              // 成员标识，如 "ben.xu", "oliver", "diz"
    nodeName: string;            // 机器/节点名，如 "mbp-harlequin", "seabass-release"
  };
  admissionMode: AdmissionMode;  // 该节点在当前 Network 下的权限状态："open" | "approval_required" | "dnd" | "closed"
  defaultForMember?: boolean;    // 可选：仅 true 时签入名片，声明本节点是该成员在此网络的默认收件节点
  capabilities: {
    summary: string;             // 节点整体职责简介
    skills: readonly SkillCapability[];
  };
  runtimeState: {
    load: "idle" | "busy" | "overloaded";
    activeTasks: number;
    availableAgents: readonly string[]; // ["antigravity", "claude", "codex"]
  };
  updatedAt: string;             // ISO-8601
  signature: string;             // NodeId 私钥对上述字段的签名，防网络内成员伪造他人身份
}

export interface NodeService {
  getSelfCard(networkId: string): NodeCard;
  updateSelfProfile(patch: Partial<{ member: string; nodeName: string; capabilities: NodeCard["capabilities"] }>): Promise<void>;
  /** 按网络切换本机 defaultForMember 声明并重签广播 NodeCard */
  updateNetworkDefaultForMember?(networkId: string, enabled: boolean): Promise<void>;
  /** 接收侧只读判定：当入站信封仅凭 member:<self> 命中本非默认节点且同网络存在唯一远端 defaultForMember 时返回该默认节点 */
  resolveRemoteDefaultMemberForInbound?(envelope: Pick<MessageEnvelope, "networkId" | "from" | "routing">): DefaultMemberNodeEntry | undefined;
  /** 按 Network 列出已发现的活跃节点名片 */
  listPeers(filter?: { networkId?: string; member?: string; skillTag?: string; onlyAvailable?: boolean }): readonly NodeCard[];
  /** 支持跨网或指定网解析选择器，如 "sensebeing/member:oliver", "ben.xu@mbp", "skill:prod-release" */
  resolveTarget(selector: string, defaultNetworkId?: string): readonly NodeCard[];
  /** 向 Transport 委派的只读可达性查询，供 Router 在能力匹配后做可达优先选择 */
  isPeerReachable?(networkId: string, nodeId: string): boolean;
  /** 从活跃路由/Gossip 投影中裁剪指定或不可达远端名片，同时保留其 (revision, signature) 防回滚/防分裂见证 */
  prunePeers?(filter: { networkId?: string; nodeId?: string; unreachable?: boolean }): { removedCount: number; removedNodeIds: string[] };
}
```

- **已验证目录持久化与防重放裁剪**：配置 `peersPath` 后，每个 `(networkId, nodeId)` 的权威记录（活跃已验签远端名片，或经 `prunePeers` 裁剪后的 `{ networkId, nodeId, revision, signature }` 防重放见证）与本机每网络最后 revision 会原子写入 `peers.json`（临时文件 + `fsync` + `rename` + 父目录 `fsync`，`0600`）。启动时逐张验签并校验裁剪见证，合并同一密钥的重复版本。每个存储的远端记录（无论活跃或已裁剪）均提供该密钥的 revision 与签名下限：旧版本、同 revision 不同签名的分裂名片，以及已裁剪同 revision 的陈旧重放均会被拒绝，跨重启持续生效；仅当同一密钥发布严格更新的已验签 revision 时才会重新恢复为活跃名片。冒用本机 `(member, nodeName)` 的远端名片仍在目录中提供该密钥的 revision 下限，且不参与端点注册、路由或 Gossip。本机只持久化 revision，下一张名片取 `max(持久化/已知 + 1, 当前毫秒时间)`。
- **名片 Gossip 与端点漂移重签**：`peer.card` 广播可随自身名片携带 `knownCards`（最多 128 张），仅包含当前经 `transport.isPeerReachable` 判定可达的活跃远端名片，防止离线/过期名片在网络中反复扩散。`refreshSelfCards()` 在 `refresh === true`、尚无名片或 `current.endpointAddr !== this.transport.endpointAddr` 时自动推进 `revision`、重签并持久化本机名片，使 DHCP 换 IP 或 Tailscale 上下线后的新端点随下一轮心跳自动扩散全网。接收端逐张验签并按 revision 单调更新目录，启动时从持久化记录恢复同一目录。内容相同的直连心跳只刷新传输端点。新 revision 触发 `node/peer-updated`，实际重连由 Transport 发出 `transport/peer-reachable`。卸载网络时保留已验签远端目录。
- **节点身份更新、成员默认收件节点与目标解析**：查询按网络为每个 `(member, nodeName)` 选取一张活跃远端名片（已裁剪记录不参与查询、路由与 Gossip）。优先选可达名片，同等可达性时按更新时间、revision、`nodeId` 依次比较。可达性变化立即影响选择，所有活跃密钥的最新已验签名片保留在目录中，供发现和重启后回退。`listPeers({ onlyAvailable: true })` 返回全部 `open + idle` 活跃名片，不在能力匹配前丢弃离线专家节点；`router` 在完成能力/技能匹配后，若命中集合中存在可达节点则优先路由到可达节点，全部离线时保留离线匹配候选供 outbox 排队。按网络自声明的 `defaultForMember: true` 签入 `NodeCard`（未启用时省略该字段以保持旧版签名兼容）并随 `peer.card` 同步全网；当选择器为 `member:<name>` 时，`PeerDirectoryService.resolveTarget`（及复用同一入口的 `TeamRegistryRouterPlugin`）在目标网络内统一收集本机与远端活跃名片：唯一节点声明 `defaultForMember: true` 时无条件仅返回该默认节点（不按 `isPeerReachable` 过滤，离线时由 outbox 排队，绝不回退到同成员其他在线节点或非默认本机 `selfCard`）；同网络同成员出现多个默认节点时立即抛出 `AmbiguousDefaultMemberNodeError` 拒绝静默多投；未声明默认节点时保持本机优先及多远端可达优先的既有规则。为兼容尚未升级的旧版发送端，`PeerDirectoryService.resolveRemoteDefaultMemberForInbound` 提供与发送端严格对称的接收侧只读判定：同网络存在唯一远端 `defaultForMember: true` 活跃名片（无论该默认节点当前在线或离线，不检查 `isPeerReachable`）且入站信封命中 `member:<self>`、未显式点名本机或本机技能、非本机自发且非 `broadcast` 时返回该唯一远端默认节点；多默认冲突或无默认节点时返回 `undefined`。显式 `member@nodeName`、`ed25519:` 选择器与已有线程 `reply`/`ask`/`settle` 不受默认节点规则覆盖，始终精确送达点名节点。未挂载的项目范围使用只读本机名片，`skill:` 优先选择远端。选择器解析和本机名片读取均不写入目录，本机发布维护 `local` 与已挂载网络的名片。

---

### 模块 3：`emitter` — 节点内消息发送器与触发源扩展 (`@the-dealer/emitter`)

职责：**提供极高自由度的消息构造与发送入口，向下统一转换为带 `networkId` 作用域的标准 `MessageEnvelope`，支持外部事件源插件（`SourcePlugin`）与本地 Agent 直接调用**。

```typescript
export interface MessageEnvelope<T = Record<string, unknown>> {
  id: string;                    // 全局唯一消息 ID (ULID/UUIDv7)
  networkId: string;             // 所属协作网络 ID（如 "sensebeing"）
  traceId: string;               // 跨节点协作会话线程 ID（支持 ask / reply 多轮交互）
  replyToId?: string;            // 回复的具体消息 ID
  idempotencyKey?: string;       // 业务幂等键，如 "feedback:dev:7778ef78:v2" 或 "alert:ae_123"
  from: {
    nodeId: string;
    member: string;
    nodeName: string;
  };
  routing: {
    mode: "unicast" | "multicast" | "broadcast" | "auto";
    targets?: readonly string[]; // 显式目标（NodeId / "member:xxx" / "skill:xxx"）；mode="auto" 时可留空交由 Router 判定
    topic?: string;              // mode="broadcast" 时的网络内子频道
    hint?: string;               // 给 Router Judge 的自然语言路由提示，如 "发给负责运行时且当前空闲的队友"
  };
  kind: string;                  // 动态消息类型，如 "task.dispatch" | "collab.request" | "alert.event" | "agent.ask" | "agent.reply"
  priority: "urgent" | "high" | "normal" | "low";
  subject: string;               // 一句话标题
  body: string;                  // Markdown 正文或 Prompt 指令
  payload: T;                    // 任意结构化扩展载荷（由各业务插件自定义 Schema）
  attachments: readonly BlobAttachment[]; // 多媒体/文件/日志包/Git Patch 列表
  createdAt: string;
  signature: string;             // 发送端 Ed25519 签名
}

export interface EmitterService {
  /** 核心发送接口：支持本地文件路径自动转 BlobTicket、自动在指定 networkId 内触发 Router 解析目标并发送 */
  emit<T>(input: EmitMessageInput<T>): Promise<EmitResult>;

  /** 注册外部事件触发源插件（如 Lark 告警轮询、Feedback 认领唤醒、Webhook、Cron） */
  registerSource(source: SourcePlugin): SourceRegistration;
  listSources?(): SourceDescriptor[];
  wakeSource?(name: string): Promise<{ name: string; woken: boolean }>;
}
```
- **内置与可扩展的 `SourcePlugin`（把 `alter-service` 触发源彻底插件化）**：
  - `plugin-source-cli-mcp`：供节点内正在运行的 Agent（AGY / Claude Code / Codex）通过 CLI 或 MCP 直接发消息。
  - `plugin-source-webhook`：本地安全 HTTP 端点（如承接 Source Hub `/feedback/wake` 或 GitLab/GitHub 事件）。
  - `plugin-source-poll-watermark`：通用水位轮询触发器，支持配置源名称和可选的 HTTP `POST /wake`。轮询失败按配置的间隔指数退避，由 `maxBackoffMs` 限制最长延迟。轮询成功或收到唤醒请求时重置退避。默认 `[dealer:source]` 日志以单行 JSON 记录首次或原因变化的失败、退避窗口变化及恢复，达到上限后抑制相同错误的重复日志。
- **源控制命令** 通过运行中守护进程的 `control.sock` 执行。`dealer source list --json` 列出已注册源及其 `wakeable` 状态，`dealer source wake <name> --json` 触发同名源的 `SourcePlugin.wake()`。空闲的水位轮询源立即开始轮询。轮询期间收到的唤醒请求合并为一次补轮询，在当前轮询结束后执行。命令无需等待轮询完成。
- **离线出站（Durable Outbox）**：`sendUnicast` 只有遇到可重试的连接类失败（允许列表内的 `ECONNREFUSED/RESET/TIMEDOUT/EHOSTUNREACH/ENETUNREACH/EHOSTDOWN/ENETDOWN/ENONET/ESHUTDOWN/DNS/截断流/超时`，或被种子 `spoolIfOffline` 接收后的 `OfflinePeerSpooledError`）才作为离线重驱交给 outbox；其中 `EHOSTDOWN`/`ENETDOWN`/`ENONET`/`ESHUTDOWN` 覆盖 Darwin/BSD 同网段 ARP 失败与本地接口切换，Node Happy Eyeballs 抛出的 `AggregateError` 仅当全部成员都是连接类失败时才整体归类为离线。签名不符、回执伪造、密码学校验失败、缺失/损坏附件、畸形中继响应、中继 `networkId` 不匹配与帧超限等确定性本地/协议错误仍然直接抛给调用方，绝不伪装成“已排队”。网络被卸载是瞬时运行态：该网络上的义务保持 `queued` 并在重新挂载后继续重驱，而不是逐目标标记 failures。首次发送与后续重驱共用 emitter 内同一个逐目标发送/分类通道：`dispatched` / `settled` / 持久 `queued` / dedup 重复回执才是 delivered；`rejected` / `failed` 是该目标的终态签名证据；`pending_approval`、内存态 `queued`、`received` 等非终态仍属于待重驱义务。某个目标失败不会中断或丢弃同批其他目标；若确定性错误与其他目标的离线义务同批出现，emitter 先把离线目标及其 queued 回执原子写入 outbox，再把该确定性错误抛给调用方。TCP 三次握手未完成时的 socket 超时（零应用字节可能离开本机）按 `ETIMEDOUT` 连接失败处理，不会标记 in-doubt；只有已建连并写出帧后等待响应超时才使用 `DeliveryTimeoutError` 并记入 `inDoubtNodeIds`。中继链路上的超时按信标证据归因：目标没有新鲜信标时，连接种子或僵尸隧道的超时只是离线可达性失败（`ETIMEDOUT`），绝不能伪装成目标执行超时。in-doubt 目标在普通定时器上仍保持暂停，只有 `transport/peer-reachable` 的真实可达脉冲、直连 peer 脉冲、`transport.isPeerReachable` 证明目标在线后的常规退避重试，或显式 `--force` 才会用同一稳定 envelope id 重发；接收端 `DeliveryLedger` / `dedup-cas` 对重复信封幂等裁决，不会重复执行。
  - `emitter/sent` 通知成功广播、目标的真实交接回执或持久 outbox 义务。签名回执无法证明执行结果，或发送后未能验证回执时，即使没有幂等键也要持久化失败义务并保留出站线程。确定未尝试的失败不会创建新的出站线程。同键重放可补发一次中断前未发出的通知。
  - 配置 `outbox` 时，`emitter` 是唯一的出站发送、路由与回执校验 owner：首次发送和后续重驱都经过同一个 `redriveOutboxItem` 通道；`mailbox/outbox` 只持久化义务、退避调度与解析后的目标，不构造线协议帧、不路由、不解析回执。它把已签名信封与附件副本原子写入 `outbox.json`，并返回一张本机签名的 `stage: "queued"` 回执，`executionReceipt` 标记 `executor: "outbox"`、`queuedOffline: true`，若种子已暂存另带 `relaySpooled: true`。
  - 多播/部分目标离线时，已确认目标的真实回执照常返回，只为不可达目标追加 queued 回执；显式目标暂时无法解析（目录中尚无该成员）同样可以入队等目录恢复。
  - 发送端自动推导的 `semantic.targetMailbox` 仅在 `router.route` 确认为单播单目标后通过 `resolveTargetMailbox(targetNodeId)` 按该目标节点解析并重签；多播、广播与未解析目标绝不向共享信封注入单端 `targetMailbox`，未尝试的单目标幂等义务在重试比对意图时按同一解析结果校验。
  - `queueIfOffline: false` 禁用新义务的离线入队和种子暂存。同键重试在解析新路由前核对既有义务，即使调用方关闭离线入队或改用广播。确定未尝试的既有义务可原子替换为新的单播或多播义务，发送前仍须持久化目标和租约。已有审批或结果不明时保留对应义务。持久 queued 回执确认交接，执行结果由最终回执确认。
  - 同一 `(networkId, idempotencyKey)` 的并发/重复 emit 在 outbox 文件锁内领取义务，重试沿用最高适用版本。接收方按信封身份串行执行门禁与派发，并让重叠的同签名副本共享处理结果。接收方仅为通过认证的信封签发未尝试回执，并在回执中携带该信封的签名供发送方核对。派发账本保留已执行和结果不明的记录，可重试的执行前拒绝会在同一信封重试时重新判定。等待审批或正在批准的信封保留原目标的待执行责任，关门时以 `approval_pending` 回执继续排队。重驱和同键重试均可核对该义务。批准后即使门禁仍关闭也返回已派发的回执。重新开放时，门禁在放行同一签名信封前注销旧审批，正在批准的义务仍保持待审批。审批取消或排空时规则拒绝，会把同一签名信封的托管撤回与 DND 队列移除原子写入持久存储。审批与 DND 队列均不再持有该副本且无先前派发时，接收方签发解除托管的未尝试回执。首次发送、同信封重试和重驱都由 outbox 在文件锁内领取发送租约，传输前持久化已解析的目标与本轮暂记的 `inDoubtNodeIds`，即使发送进程中断，恢复后也沿用原目标。结果用租约 token 原子结算。普通重驱只领取 `queued` 条目，显式同信封重试也可核对已持久交接但尚未最终确认的目标（如 DND 排队）。仅当同版本义务没有活跃租约、每个目标都有签名未尝试回执或本地未开始发送证据，且发送意图有变时，`replaceUnattemptedIdempotency` 才能创建替代义务。旧记录保留终态失败证据供线程账本查询，附件在新义务落盘后清理。意图相同的重试沿用原信封和目标。传输层跨直连、隧道和中继记录首次写入，或本机首次派发。本轮未开始发送的证据只清除本轮新增的存疑标记。确定性的本地失败在同意图重放时直接返回原错误，修正意图后可替换未尝试义务。`executor: "outbox"` 的持久 queued 回执同时被 poll-source 水位视为已确认交接（与 settlement mode 无关）。
  - 需要离队的每个 `attachments` 附件都必须通过 `attachmentPaths[blake3Hash]` 提供本地源路径；emitter 会在发送前用 `shareFile` 校验哈希/大小并把副本复制进 `outbox-blobs/`。缺失路径、路径内容与声明不符，或 `emitter/prepare` 钩子注入了无法暂存的附件时，queueing 直接被拒绝，绝不生成重启后无法服务附件的 queued 信封。重驱前还会确认每个信封附件都有暂存副本，缺失即终态本地失败并保留证据。

---

### 模块 4：`router` — 发送判断器与智能路由模块 (`@the-dealer/router`)

职责：**在 `emitter` 发送消息时运行，将未绑定具体物理 `nodeId` 的消息，精准解析为 1 个或多个目标节点的 `NodeId`**。

支持**三级可插拔路由判定链（Matcher Pipeline）**：

```typescript
export interface RouteDecision {
  mode: "unicast" | "multicast" | "broadcast";
  targetNodeIds: readonly string[];
  matchedBy: string;             // 命中的路由器插件名，如 "explicit-id" | "capability-tag" | "judge:claude-code"
  reason: string;                // 可审计的路由理由
}

export interface RouteJudgePlugin {
  name: string;
  priority: number;
  /** 给定待发消息与当前全网活跃节点的 NodeCard 列表，返回路由裁决；返回 null 则交由下一级插件 */
  decide(envelope: MessageEnvelope, candidates: readonly NodeCard[]): Promise<RouteDecision | null>;
}
```
1. **Level 1 — `ExplicitSelectorJudge`（确定性显式寻址，内置）**：
   - 当 Agent 已经通过 Skill 查看了节点列表并指定了 `targets: ["oliver@mbp"]` 或 `targets: ["member:diz"]`，毫秒级直接解析为对应 `NodeId`。
2. **Level 2 — `CapabilityRuleJudge`（标签与技能规则匹配，内置）**：
   - 当消息指定了 `targets: ["skill:prod-release"]` 或 `payload.area == "agent-runtime"`，自动筛选具备该 Skill 且 `admissionMode != "closed"`、负载最优的节点。
3. **Level 3 — `AgentLLMJudgePlugin`（AI 智能发送判断器插件，核心亮点！）**：
   - 当发送的是一条**非指向性消息**（`routing.mode = "auto"`），插件自动组装全网候选节点的 `NodeCard`（成员、能力描述 `summary/skills`、当前空闲状态 `load`），调用可配置的判断后端：
     - **`judge-backend-llm-api`**：调用轻量模型 API（如 DeepSeek / Claude Haiku / Gemini Flash）做 JSON 结构化路由选择；
     - **`judge-backend-local-agent`**：直接调用本机注册的 `agy` / `claude -p` / `codex exec` 无头判定器，决定该发给哪个或哪几个节点（支持自动拆分为单播或多播）。

---

### 模块 5：`gate` — 节点权限状态机与入站门禁 (`@the-dealer/gate`)

职责：**守护接收端节点的大门，让节点拥有对入站消息的绝对控制权**。

```typescript
export type AdmissionMode =
  | "open"               // 开放接收：验证签名与允许域后直接放行进入 dispatcher
  | "approval_required"  // 待确认后接收（Knock 敲门模式）：挂起进入本地待审批队列，通知节点主人或主 Agent 确认
  | "dnd"                // 免打扰（僅入队）：接收并持久化到待办队列，暂停自动拉起新终端，待解除 dnd 后派发
  | "closed";            // 完全拒收：直接返回 rejected 回执

export type GateVerdict =
  | { status: "allow" }
  | { status: "pending_approval"; approvalId: string; reason: string }
  | { status: "queued_dnd"; reason: string }
  | { status: "reject"; code: string; reason: string };

export interface GateService {
  getMode(): AdmissionMode;
  setMode(mode: AdmissionMode): Promise<void>;
  /** 细粒度 ACL 策略插件：例如「本机自己的其它节点或 dev 告警流免审 open，跨成员发来的新 task 需要 approval_required」 */
  registerRule(rule: GateRulePlugin): Disposable;
  /** 审批操作：确认放行单条消息（并可选将该发送方/技能加入信任白名单）或拒绝 */
  approve(approvalId: string, opts?: { trustSender?: boolean }): Promise<void>;
  reject(approvalId: string, reason?: string): Promise<void>;
  listPendingApprovals(): readonly PendingApprovalItem[];
}
```
- **极佳的人机体验**：当队友（比如 Oliver）的 Agent 给你的节点发来一条跨模块协作请求，而你处于 `approval_required` 状态时：
  - 发送方立即收到 `{ status: "admitted_pending_approval" }` 回执（知道消息已安全送达你的机器，正在等你点头）；
  - 你的机器弹出一条通知（或在你当前活跃终端显示提示），你只需运行 `dealer gate approve <id>`（或者对当前 Agent 说一句“同意 Oliver 刚发来的请求”），消息立刻进入 `dispatcher` 自动为你拉起 Orca 隔离工作区并启动 Agent 处理！
- **非默认成员节点对称接收侧防御（Receiver-Side Default-Member Guard）**：当旧版发送端不识别 `defaultForMember` 而将 `member:<name>` 组播给同一成员的所有在线节点时，`gate.evaluate` 在 `gate/evaluate` 钩子、自定义 `GateRulePlugin`、可信发送方与 `open`/`approval_required`/`dnd` 模式判定之前调用 `node.resolveRemoteDefaultMemberForInbound(envelope)`。若同网络 Peer 目录中存在唯一的远端 `defaultForMember: true` 活跃名片（不检查 `isPeerReachable`，与发送端默认选路严格对称），即无条件返回 `{ status: "reject", code: MEMBER_DEFAULT_NODE_ELSEWHERE, reason }`，并继续走既有 DND/审批托管校验与拒收台账记录；由既有 `dispatcher` 签发 `stage: "rejected"`、`handoff: "unattempted"` 的签名回执，实现零附件拉取、零入箱、零 Orca 唤醒、零 Lark 通知、零审批敲门/DND 积压，且发送端 `emitter/sent` 不会把非默认节点写入反向线程路由。
  - **严格豁免边界**（满足任一条件即跳过该守卫，继续走既有门禁流程）：`drainDnd` 排空历史托管条目、`networkMode === "closed"`（保持 `gate_closed` 拒收且不泄露远端默认节点名/ID，同时不破坏自定义规则覆盖 `closed`）、会话内控制帧（`isSessionControlEnvelope`：`semantic.type` 为 `reply`/`settle`，或已锚定于 `replyToId`/显式 `semantic.targetMailbox`/本机既有线程的 `question`；全新无目标 `question` 与普通消息对称受守卫保护）、显式 `semantic.targetMailbox`、显式 `replyToId`、本机已在 `MailboxStore.hasLocalThread`（覆盖 `default` 与命名会话邮箱的出站及已提交入站记录）持有该线程、`routing.mode === "broadcast"`、本机自发、显式点名本机 `ed25519:`/`member@nodeName` 或命中本机 `skill:`，以及冲突态/无默认节点态。

---

### 模块 6：`dispatcher` — 节点内消息派发器与执行器插件系统 (`@the-dealer/dispatcher`)

职责：**决定通过门禁后的消息在本地如何被排队、合并、限流，并最终交给哪个本地工具/工作区执行**。

我们将你在 `alter-service` 中沉淀的精华设计拆解为 **「调度策略插件 (`PolicyPlugin`)」+「终端执行器插件 (`ExecutorPlugin`)」** 两层正交组合：

```typescript
export type DeliveryStage =
  | "received"           // 网络层已验签接收
  | "pending_approval"   // Gate 挂起等待节点主人确认
  | "queued"             // 已入队（等待 Wave 聚合或等待目标工作区空闲 Idle Gate）
  | "dispatching"        // 正在创建本地资源（如 Orca worktree / terminal）
  | "dispatched"         // 已成功投递给本地 Agent 并获得终端回执
  | "settled"            // 本地 Agent 已完成处理并结案（附带结果摘要或 Reply）
  | "failed";            // 派发异常（保留现场与恢复游标）

export interface DispatchPolicyPlugin {
  name: string;
  /** 对入站消息进行去重、水位检查、波次合并或等待工作区空闲 */
  process(envelope: MessageEnvelope, next: (batch: readonly MessageEnvelope[]) => Promise<DispatchReceipt>): Promise<DispatchReceipt>;
}

export interface ExecutorPlugin<C = unknown> {
  name: string;                  // first-class: inbox, desktop apps, terminal CLIs, orca; legacy aliases: orca-spawn, orca-wave, agent-pty
  /** 检查目标执行环境是否空闲可用（供 Wave Coalescer 的 Idle Gate 调用） */
  checkIdle?(config: C): Promise<{ idle: boolean; reason?: string }>;
  /** 真正执行派发（如创建 Orca 工作区、启动终端、发送 Prompt），返回可持久化的外部资源回执 */
  execute(batch: readonly MessageEnvelope[], context: ExecutionContext, config: C): Promise<ExecutionReceipt>;
}
```

#### 内置服务与插件职责

1. **调度策略插件 (`packages/plugins-policy/`)**：
   - **`plugin-policy-dedup-cas`**：基于 `idempotencyKey` 与单调代次水位（`claim_version / revision`）的本地持久化状态账本。水位按共享回执判定记录已完成或持久排队的交接；明确的执行前失败、待审批或非持久排队恢复旧水位。执行结果未明时保留新水位，重启后继续阻止同代次重复派发。
2. **持久化信箱、出站 outbox 与唤醒重驱 (`packages/mailbox/`)**：
   - **`MailboxStore`**：持有宿主无关 bindingRevision CAS，在 SQLite WAL 写事务内校验启动提交、延迟、路径更新和投递结算。唯一信箱账本 `mailbox.sqlite` 持久化逻辑信箱、单未决租约 `dlv_*`、唤醒目标与方向化线程路由，以提交后的事件唤醒消费者。`resolveReplyTarget` 按 `(networkId, peerNodeId)` 严格隔离 `targetMailbox`（多播、广播及未解析出站记录不充当单 peer 邮箱路由，跨 peer 绝不借用其他成员的回复邮箱），同时保持本机线程亲和不变。`assertAckableLease` 在发送前只读校验 `--ack` 租约，`pruneOutboundThreadRecord` 只允许删除孤儿 `outbound:` 记录，并按剩余记录自身的信封重算线程状态与 settlement。
   - **`OutboxStore`**：发送端唯一的持久化出站义务账本（`outbox.json` + `outbox-blobs/`）。`claimIdempotency` 在目录锁内按 `(networkId, idempotencyKey)` 原子创建或加入义务，并发调用只能有一个 claim owner；同一条信封幂等入队，记录未确认的目标节点、已确认回执 `deliveredReceipts`、每目标终态失败 `failedReceipts` / `failedNodeIds`、可能已执行但回执超时的 `inDoubtNodeIds`、附件暂存路径、中继已暂存目标、尝试次数与下次退避时间；只有经 emitter 统一校验、属于确认交接阶段的真实回执才标记 `delivered`，签名拒绝/派发失败/本地完整性错误按目标记录并保留暂存证据，全部目标最终交付或确定未尝试的义务被替换后，先落盘回执与终态，再清理对应暂存文件。无幂等键/非胜出终态历史受 `MAX_RETAINED_TERMINAL_OUTBOX = 200` 有界压缩，同时始终保留每个 `(networkId, idempotencyKey)` 的最新未替代胜出声明（含原始目标与重放回执）以及全部非终态/未结替代项。原子写入后通过 `LedgerSnapshot.update` 原地更新 stat 校验缓存，无变更的 `prepareSend` 与已释放的 `releaseAttempt` 跳过克隆与落盘，只读计数/到期预检（`queuedCount` / `hasDueQueued` / `hasEligiblePeerQueued`）零克隆返回。本轮租约只能清除本轮新增且已有明确结论的存疑标记。历史存疑标记需要目标确认最终交付才能清除。签名回执表明执行中断或结果未知时，出站线程仍保持未结。后续拒绝或失败仍保留之前发送结果的不确定性与已确认的持久交接。中继持有的副本在目标确认最终交付前继续阻止替换和终态失败判定，目标拒绝或确认排队交接均不解除中继托管。只有带明确未执行标记的签名拒绝可证明本次未尝试，先前的 DND 排队交接只有凭同一信封签名绑定的明确取消回执才能解除。已停放的 DND 条目在任何门禁模式下都报告结果未知，防止改投其他节点。`queued` / `delivered` / `failed` 是账本状态，不是进程猜测；仍有可交付目标时条目保持 `queued`。读取 v1 账本时只在内存中投影，启动或写入时才在目录锁内原子升级为 v2。v1 空目标条目只在选择器均为明确节点 ID 时固定目标并保留存疑标记。其余 v1 空目标待投递条目停放为存疑失败，继续占用槽位，直至操作员明确重入队。v2 路由前的声明和未能解析选择器的义务使用 `unresolvedRoute` 允许重驱解析路由，发送前必须持久化目标与存疑标记。
   - **`OutboxRedriveService`**：outbox 的唯一自动重驱调度 owner，但**不**构造线协议帧、不路由、不解析回执：它通过 `deliver` 回调把条目交给 emitter 的 `redriveOutboxItem`，只持久化返回的确认回执、逐目标失败结论与退避状态。同一 `(networkId, threadId)` 的排队事件按 `createdAt` 因果 FIFO 重驱：队首事件仍在退避、in-doubt 或被 `--id` 排除而未交付时，后续事件不得越过它先发，其他线程不受影响；只有 `--id ... --force` 显式指定单条义务才允许越过同线程队首。`node/peer-updated` 仅对以 `direct: true` 标记的真实可达事件触发；`transport/peer-reachable` 覆盖睡眠唤醒后 `NodeCard.revision` 不变、以及仅通过种子 gossip 或 tunnel 重连的场景（`via: tunnel` 绕过 2s 节流）。两者统一按 `(networkId, nodeId)` 做 2s 节流并按 `(networkId, nodeId, includeUnresolved)` 合并排队中的脉冲，只强制该目标，其他条目保持原退避；其中等待对端人工审批的 `approvalPendingNodeIds` 目标在自动脉冲下仍严格遵守 `nextAttemptAt` 退避（仅显式 `dealer outbox flush --force` 可覆盖）。可达脉冲携带的是 liveness 而非身份，无法解析未知 selector：`transport/peer-reachable` 只处理 `pendingNodeIds` 已包含该 node 的可投递义务（无匹配义务时零 flush、不重写 `outbox.json`）；只有 `node/peer-updated` 以 `includeUnresolved: true` 同时重试标记为 `unresolvedRoute` 的未解析义务，让身份目录新增的 NodeCard 真正完成路由解析。另以 2s unref 定时器单飞巡检（`tickPending` + 零克隆 `hasDueQueued` 预检，不向队列堆积冗余任务）。总尝试 deadline 在 emitter 内部逐目标递减，outer race 不再丢弃已获得的回执；超时发生在可能已抵达目标的 in-flight 发送时，该目标记入 `inDoubtNodeIds`。定时重驱先在只读快照中筛选可发送目标，头部条目无可发送目标时仍阻塞同线程后续条目。重驱进入 emitter 时必须持有有效租约，路由和发送均以账本读取的最新条目为准。普通定时器不会把 in-doubt 目标当普通离线重试；但只要 transport 的 `isPeerReachable` 证明其仍在线（例如慢执行器超过尝试 timeout、或回复包丢失而目标从未离线），下一次常规退避就会用同一稳定 envelope id 重新驱动，并由接收端 `DeliveryLedger` / `dedup-cas` 幂等收敛；`--force` 与真实可达脉冲同样有效。网络卸载不产生终态结果：外部目标保持 `queued` 并保留既有 `inDoubtNodeIds`，重新挂载后继续。失败按 2s → 30m 指数退避，`stop()` 等待当前队列收敛；进程退出后义务仍在磁盘上，由下一次守护进程启动或 CLI `outbox flush` 继续。确定性本地/协议失败的条目只能由操作员显式 `dealer outbox requeue --id <message-id>` 恢复：无签名的失败目标与 `markFailed` 保留的未尝试目标重新进入 pending，尚未解析的选择器保持空 pending 交由 router 重新解析，仍在 in-doubt 的目标继续受 `--force` / 直连脉冲门禁；签名拒绝等终态证据不会被重开或自动重试，暂存证据只在全部目标交付后才删除。
   - **`WakeupRedriveService`**：宿主无关注册表与调度核心，取代易失的 wave-coalescer；以下 Orca 原生排队投递、生命周期静止检查、终端/Chat 操作与轮转由注入的 `packages/plugins-orca` WakeupDriver 唯一实现。普通唤醒直达采用 **Orca 原生排队投递**（终端与 Run 统一经 `sendOrcaOrchestrationWakeup` 调用 `orca orchestration send --from dealer --to <term_handle|run:id> --type handoff --delivery queue`，Chat 经 `sendOrcaChatMessage` 调用 `orca agent send <orcaSessionId> <pointer>` 不带 `--now`），由 Orca 原生排队、防打断并隔离人类输入草稿：已绑定 `terminalHandle` / `orcaSessionId`（非轮转）O(1) 跳过前置 `worktree ps` / 空闲探测直接排队投递；未绑定工作区仅选定活跃目标即直达排队投递，不再因 Agent 忙碌或子工作区在途而阻塞；已绑定旧句柄返回 `terminal_not_found` 等明确 pre-effect refusal 时不残留 `deliveryInDoubt`，自动清理失效句柄转入 `recover-absent` 核验后重开新会话并直达投递；失败携带 `orchestrationRequestId`（且非 `retry_not_replayable`）时栈内最多 `--retry-request` 重放 1 次，绝不回退 `orca terminal send`。仅三类破坏性生命周期切换（`rotateAfterWaves` 退休关闭旧 tab、standing worktree `exclusiveTerminal`/`exclusiveChat` 做 `git fetch/merge`、`recover-absent` 核验旧绑定确已退出）及 `probeSlot()`（`maxConcurrency > 1` 槽位池溢出观测）保留 `checkOrcaWorkspaceIdle` / `checkOrcaChatWorkspaceIdle` 静止门禁。租约确认后达到 `completedWaves` 阈值时，只有退场槽位自身 Agent 及归属其 pane 的子工作区全部 `done` 才允许轮转，随后在同一 Orca 工作区新建独立 Agent 会话 Tab，并把 `wakeTarget.driverConfig.terminalHandle`、`retiredSessionId` 与 `retiredTerminalHandle` 一并原子提交；替换句柄落盘后立即以 `orca terminal close --terminal <handle> --json` 关闭退场 Tab，绝不发送 `/new` 原地重置，也不再写入旧 Tab。关闭失败不阻塞唤醒：`retiredTerminalHandle` 保留在持久化目标中，每次唤醒都按最新归属重新校验并重试关闭，暂时性失败以非致命 `warning` 上报且不吞错，确认关闭前不启动下一次轮转；退场终端已不在工作区清单中时视为关闭已确认并清除该句柄，而 Orca 明确拒绝关闭（例如 Tab 被 pin）时不再反复重试，而是把该唤醒目标置为 parked（`deliveryInDoubt`）等待人工核对。确认关闭前该句柄保持预留，其他槽位不得选中它。固定工作区默认 `rotateAfterWaves = 1`，每波独占新会话 Tab，首波也不会劫持用户已手动打开的会话 Tab。首次在工作区解析出的 Orca 终端句柄随 `wakeTargets` 持久化，后续波次优先复用同一终端（含已标记 orphaned 但仍 connected 的 TUI），避免固定工作区在多终端之间漂移。
     `MailboxStore.ack()` 在同一事务内完成租约结算。若还有排队邮件或已安排唤醒，且投递未被存疑围栏暂停，则清零唤醒截止时间和重试次数，提交后立即触发下一波。重驱服务通过可选的 `WakeupDriver.subscribeReadiness` 为退避中的 Chat 信箱维护 `orca agent wait <lastSendRequestId>` 订阅（就绪事件提前触发检查，250ms 内返回交回原退避定时器，后台每 30 秒最多对账一次；终端面由 Orca 原生排队投递，不再轮询 `terminal wait --for tui-idle`）。服务停止时取消订阅和正在进行的就绪等待。

     槽位信箱（`stream:<base>:<slot>`）默认继承基础流的 `topicBindings`，在共享的固定 Orca 工作区内各自打开独占的终端标签页，并按父窗格归属检查子工作区是否空闲。固定 Orca `wave` 绑定（`orca` 且有效模式为 `wave`，或 `orca-wave`，不与 `runId`/`terminalHandle`/`sessionId` 或已编号流混用）还可通过 `maxConcurrency`（整数 `1..16`，缺省 `1` 保持严格串行）声明有界并发会话槽位池：全新线程入站时在 `serializeMailboxInitialization(store, baseMailboxId)` 串行围栏内两阶段选槽（第一阶段先基于进程内 in-flight 与 SQLite `inspectSlotObligations` 短路跳过忙碌/围栏槽位，再对空闲候选调用 `probeSlot` 选择首个就绪槽位 `stream:<base>` 或 `stream:<base>:2..N`；全部忙碌时第二阶段排除围栏槽位，按最小活跃积压 `queuedCount + leasedCount` 与最小槽位号回压，全围栏则回落 `baseMailboxId`），随后在释放入队锁后唤醒目标槽位，在同一常驻 Orca 工作区内打开独立新会话 Tab（不新建 git worktree）；已有线程后续消息、显式 `targetMailbox`/`payload.mailbox`、会话内控制帧（`isSessionControlEnvelope`：`reply`/`settle` 与已锚定 `question`）与上游已编号流绝不重分槽位；全新无目标 `dealer ask`（`collab.question.v1`）作为新线程正常参与槽位池选择，后续追问/回复锁定原槽位。组合根 `slotInheritsBaseWakeTarget` 与 `refreshTopicBindings` 对配置了 `maxConcurrency > 1` 的绑定（含 `'*'` 兜底与显式 `mailboxId`）放行未显式覆盖的 `2..N` 副槽继承与配置同步。
     外部来源通过 `context.runtime.probeSlot(mailboxId)` 只读查询槽位。`MailboxStore` 从未确认邮件、唤醒围栏、线程账本和持久 outbox 推导当前义务，按网络及消息关联回复，并排除同一消息的回环投递。其中 `deliveryInDoubt` 优先于 `pendingWake` 显式区分围栏停摆态（`fenced: true`，原因为 `wake_fenced` / `session_wake_fenced`）与活跃待唤醒态（`wakeup_pending` / `session_reply_pending`），且 `probeSlot` 在槽位自身或其关联会话信箱处于进程内在途唤醒或 claim 期间仍优先返回 `wakeup_in_flight`（不设 `fenced`），围栏落地后返回 `{ busy: true, ready: false, fenced: true, reason }`，既保持旧调用方不误清租的安全兼容，又向新调用方暴露明确的一等围栏语义。发送进程若在写入出站线程前中断，槽位探测只读投影存续的 outbox 义务。启动和重驱按原 outbox 创建时间补齐出站线程与回复路由。替换和槽位释放共用一条失败判定。没有待投递、存疑或托管义务时，每个失败目标仍须有绑定该信封的明确未执行回执或本地未发送证据。无目标的失败也须有明确的未尝试记录。本机未确认邮件继续阻塞槽位。`WakeupRedriveService` 发现未结账本义务时直接返回忙碌，包括终端消失后仍未结的远端请求。账本无阻塞义务时，才由注入的 driver 判断宿主是否仍在处理或可以接收新波次。Orca 复用终端、子工作区与轮转空闲检查。`orca-run` 还检查监督 worker 和协调者的活动，无法观测时保持忙碌。允许自动创建的固定槽位通过只读工作区清单确认可创建性，实际创建留在投递路径；投递前只在权威探测返回 `Workspace not found` 时按需创建并重新探测，已存在的工作区不再为每次唤醒支付清单查询。接收方托管的 `fixed` / `wave` 主题工作区在具备本地 `repoRoot`、未绑定 Orca Run 或固定终端时默认允许自动创建，预设生成、主题绑定同步与波次入队共用同一策略函数；发送方 payload 指定的工作区永远不能触发创建。未持久化自身 `wakeTarget` 的 `stream:<base>:<slot>` 二次槽位，仅在组合根的权威主题绑定判定该副槽实际继承基础流时，才由已注册 driver 只读投影基础流的工作区目标，不写入 `MailboxStore`，也不继承兄弟槽位的终端、pane 或会话身份；显式副槽覆盖（即使执行器不预创建 `wakeTarget`）绝不继承，缺失目标本身不构成继承证据。探测故障上报并拒绝接单。入站持久化阶段的 `resolveSessionWakeTarget` 属于可选会话唤醒富化：Orca 驱动仅在明确判定可执行文件缺失（`ENOENT`，即 `isCommandNotFoundError`）时静默返回 `undefined`，不在非 Orca 节点伪造不可达唤醒目标；其余启动失败（如 `EACCES`/`EAGAIN` 等权限或资源错误）与清单探测异常均向上抛出，由 `WakeupRedriveService` 捕获并通过 `onError`/`lastError` 留存诊断后继续尝试其余驱动，绝不阻断消息入库。
3. **Ring-2 执行器插件 (`packages/plugins-executor/`、`packages/plugins-orca/`、`packages/plugins-agent-host/`)**：
   - **投递结算与未知结果**：`MailboxStore.beginWakeDelivery` 在外部命令或终端注入前持久化 `deliveryInDoubt`。成功回执可结算投递，认领或确认与持久化投递见证匹配的消息也可结算指针投递。进程已启动后的错误、abort 或进程中断保留围栏与原因；命令边界确认该次进程从未启动的失败（`CommandNotStartedError`）以及投递前的准备失败（工作区/终端解析、权威空闲门禁、参数校验）按 1s → 2s → 5s → 10s 指数退避重试。后续入队、强制 flush 与重启均不能自动重放未知结果。成功结算只覆盖预览序号水位内的消息，新入队消息保留 `enqueue` 决定的截止时间；会话帧即时唤醒，普通波次仍遵守 coalescing。存在 `WakeupRedriveService` 时，`plugins-agent-host` 执行器只做持久入队并调用 `wakeup.notifyMailbox` 异步交接，所有波次唤醒、workspace trust 准备、coalescing 与重驱均由 `WakeupRedriveService` 唯一驱动并绑定守护进程 `stopController.signal`，不阻塞入站 RPC 超时；`WakeupRedriveService.activeCount()` / `onIdle()` / `quiesce()` 纳入 `isIdleForRestart()`、`drainForStop()` 停机提交点与离线 CLI 退出结算（含异常路径），先阻断新唤醒调度再等待在途宿主回合完成，并按权威待决信箱义务启动后台守护进程接管，防止优雅重启或短命 CLI 撕断正在进行或新成熟的宿主回合；无 `WakeupRedriveService` 的独立插件调用仍复用同一 `deliverAgentHostWakeTarget` 原语。
   - **Orca spawn 持久交接与启动围栏**：工作区创建并完成信任配置后，交互式任务先写入 `task:<id>` 信箱与 wakeTarget，再启动终端或更新备注；命名宿主执行器也在入队后保持成功交接，唤醒失败不撤回信箱义务。所有终端创建统一经单一启动入口 `launchFencedOrcaWorkspaceTerminal`：命令前调用 `beginWakeDelivery(mailboxId, revision)`（不带 `deliveredSequence`，避免并发认领提前抹除未落盘句柄）持久化 `deliveryInDoubt` 并捕获当前 `completedWaves` 用于轮转扣减；默认新鲜会话（`rotate`、`spawn-unbound`、无 `sessionId` 的 `recover-absent` 以及默认 `orca-spawn`）经统一准入函数 `canUseNativeOrcaAgentLaunch` 调用原生 `orca agent launch --agent <agent> --worktree <selector> --surface terminal --json`（不传 `--prompt`），严格校验 `result.outcome.kind === 'terminal'` 与非空 `result.outcome.handle`，绝不静默回退 `terminal create`；自定义 `interactiveCommand` / `resumeCommand`、`sessionId` 续接走 `orca terminal create --command`，非任务裸 shell 走极简 `sendOrcaTerminalText` 写入启动命令。启动成功后统一经 `commitWakeLaunch` 原子提交新句柄、轮转退休句柄与 `retiredCompletedWaves` 扣减（清除启动围栏并保留 `pendingWake: true`），随后与全部活跃会话复用路径共享同一 Orca 原生排队投递主链：`beginWakeDelivery(deliveredSequence, pinnedSession)` → 终端与 Run 调用 `sendOrcaOrchestrationWakeup`（`orca orchestration send --from dealer --to <handle|run:id> --type handoff --delivery queue --json`，强校验 `parsed.ok === true` 且存在非空 `result.messageId`，带 `orchestrationRequestId` 时栈内至多 `--retry-request` 重放 1 次），Chat 调用 `sendOrcaChatMessage`（`orca agent send` 不带 `--now`）→ `completeWakeDelivery`，彻底消除旧版 PTY 截屏与 `tui-idle` 等待卡死。OS 确认未启动（`CommandNotStartedError`）、Orca 明确拒绝启动（无 `operationId` 的 `ok:false`）、工作区选择器歧义或明确 pre-effect refusal（`effectsApplied === false` / `terminal_not_found` / `chat_not_found` / `no_active_sender_terminal`）按 `deferWakeAttempt` 退避、自动转 `recover-absent` 或撤防而不留死围栏；中断、带 `operationId` 的不明确失败、畸形回执、缺失句柄/缺失 `messageId`、不可重放或重试失败及持久化失败均保留未知结果围栏（启动期无 `pendingDelivery`，指针投递期携带 `pendingDelivery` 支持消费自愈与告警），禁止重启后盲目重建。所有 post-await 延迟与结算同样校验 `bindingRevision`，旧尝试绝不覆盖并发新绑定，新绑定立即重驱。任务专属 Tab 在最终投递检查时仍须存活，消失时只为该任务创建替代 Tab，绝不借用其他 Agent 或裸 shell。单次 `CommandNotStartedError` 不代表整个执行无副作用；只有尚未交接或发生外部修改的执行器边界才能标注 `beforeExternalEffect` 供 dedup 回滚。
   - **宿主会话身份**：`packages/plugins-agent-host` 唯一负责独立 CLI / 桌面 App 宿主身份映射、启动回执解析、共享会话标题生成（`buildAgentHostConversationTitle` / `buildCodexThreadName`）、按波次/时长自动轮转判定（`isAgentHostRotationDue`，覆盖 `rotateAfterWaves` / `rotateAfterMs`、`sessionStartedAt`，仅在无未决租约时触发）、`syncAgentHostTopicWakeTarget` 流式队列绑定同步与接收端宿主会话深链解析（`resolveAgentHostSessionLink`，返回宿主无关 `SessionLinkResolution`）；Orca TUI Tab 的 sessionId、paneKey、退休来源及 fresh interactiveCommand / 模板 resumeCommand 由 `packages/plugins-orca` 唯一持有，存入 opaque driverConfig，核心不解释这些字段。显式 `sessionId` 原样保留；Claude 缺省名称由信箱 ID 可逆编码，Dot/Grok 使用原始信箱 ID。Codex（`codex` / `codex-cli`）全模式统一通过 `codex app-server --stdio` JSON-RPC 2.0 协议驱动（`initialize` → `initialized` → `thread/start`（带 `threadSource: 'user'`，新建/轮转后调用 `thread/name/set` 设置简洁侧边栏标题，旧服务端 `-32601` 兼容降级）或 `thread/resume`（不覆写用户标题；在信箱唤醒路径下若明确返回 `-32600` active writer 占用且无未决租约、无 `bindingRevision` 变更，则在同一连接安全自动轮转到 `thread/start(threadSource:'user')` + `thread/name/set` 并在 `completeWakeDelivery` 同步提交新 `sessionId`/`deliveredSessions`，同时保留既有 `configuredSessionId`，配合受保留水位保护的已提交会话深链对账完成幂等纠偏）+ `approvalPolicy: 'never'`、`sandbox: 'danger-full-access'` → `turn/start` → `turn/completed`），使新建与续接会话原生可见于 ChatGPT.app（Codex Desktop）侧边栏；不支持 `agentProfile`（改由 `~/.codex/config.toml` 配置默认项），`turn/start` 被显式拒绝前的失败以 `CommandNotStartedError` 退避重试，发送 `turn/start` 后的中断或非 `completed` 状态保留 `deliveryInDoubt` 围栏。原生 Antigravity App（`antigravity-app`）不再依赖外部 `antigravity-app` CLI，改由内置 Sidecar（`the-dealer-antigravity-app`，`bin/antigravity-app-bridge.js`）通过 `0600` 本地 AF_UNIX Socket 桥接驱动：`spawn` 或无 `sessionId` 时按 `workspacePath` 匹配本机真实 Project（忽略虚拟 sidecar 项目）并调用 `ConversationService/CreateConversation` 创建原生会话；`wave`/`fixed` 续接先调用 `ConversationService/GetConversation` 校验忙闲与存在性（`RUN_STATE_RUNNING`/`RUN_STATE_CANCELLING` 返回可重试 `CommandNotStartedError` 不触发 `deliveryInDoubt`；无未决租约且非显式固定 UUID 遇 `NotFound` 时在校验 `bindingRevision` 与无租约后安全自动轮换，旧 `sessionId === mailboxId` 配置自动新建自愈），空闲时以 `shell: false` 调用 `agentapi send-message --as-user`；Socket 缺失/拒绝连接或前置拒绝保持可重试，跨边界后断连/超时/非明确失败进入 `deliveryInDoubt` 围栏；`resolveAgentHostSessionLink` 对 `antigravity-app` 保持返回 `undefined` 且不写入 `agy` CLI `trustedWorkspaces`。无身份的独立 `agy run` 成功后清除自动宿主唤醒绑定，信箱仍可手动读取。已有 fixed 会话不从任务输出重新推断身份。
   - **`executor-orca`（Orca 工作区执行器）**：以 `mode: spawn | wave | fixed` 选择新建子工作区、波次投递或固定会话；负责协作 Request、告警流与常驻工作区投递。
   - **Desktop App 执行器**：`executor-claude-app`、`executor-chatgpt-app`、`executor-antigravity-app`（内置 Sidecar AF_UNIX 桥接，通过 `dealer setup apply-preset --host antigravity-app` 自动安装启用并支持 `--rotate-after-waves` / `--rotate-after-ms`），以同一 `mode` taxonomy 连接桌面会话。
   - **Terminal CLI 执行器**：`executor-claude-code`、`executor-codex-cli`、`executor-antigravity-cli`；独立 `antigravity-cli` 支持 `spawn` / `inbox-only`，其余模式使用 `orca` 或 `antigravity-app`。
   - **`executor-inbox`（持久化人工收件箱）**：`mode: inbox-only` 时只写入 Durable Mailbox，不启动外部进程。
   - **Backward-compatible aliases**：`orca-spawn`、`orca-wave` 与 `agent-pty` 继续解析为对应的一等执行器与会话模式，兼容既有配置。

---

## 四、 配套 Agent Skill 与 CLI 控制面设计 (`dealer-skill`)

项目内置一套标准 `SKILL.md`（可一键安装到 `~/.gemini/skills/the-dealer`、`~/.claude/skills/the-dealer`、`~/.agents/skills/the-dealer`），让任何 Agent 都能通过极为简洁的 `dealer` CLI（全部支持 `--json` 结构化输出）操控全流程。转发到运行中守护进程 `control.sock` 的 `/cli-stream` 控制 RPC 同时受可重置 `inactivityMs`（默认 `45s`，由服务端 `15s` `keepalive` 刷新）与不可重置总超时 `totalTimeoutMs` 约束：普通命令与 `node down` 上限 `60s`，`outbox flush` / `gate drain` 上限 `180s`，`inbox check --wait --timeout-ms <N>` 为 `N + 30s`，仅无 `--timeout-ms` 的显式 `inbox check --wait` 保持无总超时等待；客户端超时断连后服务端 `abortIfActive` 立即清理 `keepalive` 定时器并中止 `AbortSignal`。

| 场景分类 | Agent 调用的 CLI 命令示例 | 作用说明 |
| :--- | :--- | :--- |
| **1. 挂载与管理节点** | `dealer node up --name mbp-harlequin --member ben.xu --team sensebeing --json`<br>`dealer node card set --summary "..." --add-skill prod-release:"..." --json` | 启动本机 P2P 守护进程，设置节点身份与能力名片并实时广播到全网 |
| **2. 切换节点权限门禁** | `dealer gate mode approval_required --json`<br>`dealer gate list --json`<br>`dealer gate approve <approval_id> --trust-sender --json`<br>`dealer gate trusted [--network <id>] --json`<br>`dealer gate trust <selector> --network <id> --json`<br>`dealer gate untrust <selector> [--network <id>] --json` | 自由切换 `open / approval_required / dnd / closed`，审批跨节点消息，并持久化查看、授予或撤销可信发送方（`dnd` 仍入队、`closed` 仍拒收） |
| **3. 发现全网节点与能力** | `dealer peers list --skill ios-crash-triage --only-available --json` | Agent 发送前可自主查询当前在线的队友节点及其能力描述与空闲状态 |
| **4. 发送消息（定向/多播/广播/AI路由）** | **显式定向**：`dealer send --to member:oliver --kind collab.request --subject "..." --body "..." --attach ./repro.log --json`<br>**AI 智能判断路由**：`dealer send --auto-route --hint "找负责运行时且空闲的节点排查此报错" --body "..." --json`<br>**全网/频道广播**：`dealer broadcast --topic team.sensebeing --subject "..." --body "..." --json` | 一条命令完成跨机器、跨团队成员的实时消息与大附件投递，支持 `--wait-receipt` 或异步流式回调 |
| **5. 配置节点内收发派发器** | `dealer setup apply-preset --host orca --mode spawn --topic collab.request.v4 --agent codex --json`<br>`dealer route add --type local-agent --command codex --json`<br>`dealer source add lark-alert --config ./alerts.yaml --json` | Agent 通过命令直接生成 `patch.yaml`，热挂载新的触发源或本地 Orca/Agent 派发规则 |
| **6. 查看与重驱离线出站** | `dealer outbox list --status queued --json`<br>`dealer outbox flush --id <message-id> --json`<br>`dealer outbox flush --force --json`<br>`dealer outbox requeue --id <message-id> --json`<br>`dealer thread prune <message-id> [--force] --json` | 查看持久化出站义务；对端恢复或目录恢复后立即重发。`queued` 回执表示消息已持久保存，可安全确认本地收件租约，无需轮询等待；`dealer outbox requeue` 仅用于操作员显式重试无签名的本地/协议失败目标。`thread prune` 用于清理发送未承诺时遗留的孤儿 `outbound:` 线程记录：它拒绝 `inbound:` 记录，并在 outbox 仍持有该消息的 `queued`/`delivered` 义务时要求显式 `--force` |

---

## 五、 技术栈与仓库目录结构设计

为了同时达到 **「像 DeepSeek Harness 一样极致的插件可编程性」** 与 **「Rust Iroh 级别的千节点 P2P 高性能」**，建议采用 **TypeScript (Node >= 22, pnpm workspace) + Rust (`iroh` Core Sidecar/Addon)** 混合架构（同时提供 `plugin-executor-script` 与 `plugin-source-script` 让现有的 Python 脚本也能零改造接入）：

```text
the-dealer/                                 # 独立开源仓库根目录（建在 alter-service 相邻目录）
├── Cargo.toml                              # Rust Workspace（编译高性能 Iroh P2P 网络引擎）
├── pnpm-workspace.yaml                     # TypeScript 插件与内核 Workspace
├── package.json
├── README.md                               # 英文主文档（The Dealer 品牌与架构图）
├── README.zh-CN.md                         # 中文完整文档
├── docs/
│   ├── architecture.md                     # 微内核 (Cordis-style) 与六大模块架构设计
│   ├── wire-protocol.md                    # Envelope 签名、QUIC 流、Gossip 与 BlobTicket 规范
│   └── plugin-guide.md                     # 如何用 30 行代码编写 Source / Router / Gate / Executor 插件
├── native/
│   └── dealer-iroh-engine/                 # Rust 实现的 Iroh P2P 核心层 (iroh-net + iroh-gossip + iroh-blobs)
│       ├── Cargo.toml
│       └── src/
│           ├── lib.rs                      # 暴露给 TS 内核的高性能 IPC / NAPI 接口
│           ├── endpoint.rs                 # Ed25519 NodeId、mDNS 局域网发现、QUIC NAT 穿透连接池
│           ├── gossip.rs                   # HyParView + PlumTree 节点名片同步与千节点频道广播
│           └── blobs.rs                    # BLAKE3 多媒体与大文件分块流式传输
├── packages/
│   ├── kernel/                             # @the-dealer/kernel：Context、Service 注入、Typed Events、Reversible Effects、Profile/Patch Loader
│   ├── core-types/                         # @the-dealer/core-types：NodeCard、MessageEnvelope、DeliveryReceipt 唯一 Schema 真源
│   ├── process-lock/                       # owner 文件记录格式与进程实例存活判定
│   ├── fs-atomic/                          # 原子写入/复制、append-only 持久日志与共享目录锁的唯一实现
│   ├── transport/                          # @the-dealer/transport：TransportService 接口与 Iroh Engine 桥接插件
│   ├── node/                               # @the-dealer/node：节点身份密钥管理、NodeCard 签名广播、PeerDirectory
│   ├── emitter/                            # @the-dealer/emitter：消息组装、附件自动转 Blob、SourcePlugin 宿主
│   ├── router/                             # @the-dealer/router：三级路由链（Explicit -> Tag Rule -> AI/Agent Judge）
│   ├── gate/                               # @the-dealer/gate：open / approval_required / dnd / closed 状态机与 ACL 规则
│   ├── dispatcher/                         # @the-dealer/dispatcher：入站账本、Policy 链与 Executor 宿主
│   ├── mailbox/                            # @the-dealer/mailbox：持久化信箱账本、租约、方向化线程路由、出站 outbox 重驱与 WakeupRedriveService
│   ├── subprocess/                         # 通用 OS 子进程、PATH 查找与单行文本工具；零内部包依赖
│   ├── plugins-orca/                       # Orca workspace、原生排队投递、生命周期静止门禁、wakeup drivers、executors
│   ├── plugins-agent-host/                 # 宿主 descriptors、CLI/App 调用与会话、host driver、named executors
│   ├── plugins-source/                     # 官方内置发送触发源插件包
│   │   ├── source-webhook/                 # 本地 HTTP Webhook 接收器
│   │   ├── source-poll-watermark/          # 通用单水位轮询触发器（可配置对接 Lark / SourceHub / Monitor）
│   │   └── source-script/                  # 挂载任意外部 Python/Shell 脚本作为消息源
│   ├── plugins-router/                     # 官方内置智能路由判断器插件包
│   │   ├── router-llm-api/                 # 调用 OpenAI/Anthropic/DeepSeek兼容 API 根据 NodeCard 判定目标节点
│   │   └── router-local-agent/             # 调用本机 Claude Code / Codex / AGY headless 判定目标节点
│   ├── plugins-policy/                     # 官方内置入站调度策略插件包
│   │   └── policy-dedup-cas/               # 幂等水位与版本 CAS 防重插件
│   ├── plugins-executor/                   # 宿主无关 inbox、notify、raw agent-pty 与副作用工具
│   ├── plugins-lark-notifier/              # Lark 配置真源、验证器与持久化通知
│   └── cli/                                # @the-dealer/cli：`dealer` 与 `dealerd` 命令行入口及内置 Profiles
└── skills/
    └── the-dealer/                         # 配套 Agent Skill（一键安装至 ~/.gemini/skills 或 ~/.claude/skills）
        ├── SKILL.md                        # 供 Agent 阅读的挂载节点、查节点表、发消息、配派发器完整指令
        └── references/
            ├── profile-And-patch-spec.md
            └── writing-custom-plugins.md
```

---

## 六、 分阶段实施路线图（Roadmap）

一旦你确认上述模块契约与目录结构，我们将在相邻目录创建新仓库（如 `/Users/ben.xu/orca/workspaces/the-dealer` 或你指定的平级路径），分 4 个高内聚阶段推进实现：

1. **Phase 1 — 微内核与核心契约底座 (`kernel` + `core-types` + `node` + `gate` + `dispatcher` 状态机)**：
   - 实现类 Cordis 的 `Context / Service / Typed Events (emit, waterfall, bail, serial) / Reversible Effect / Profile & Patch Loader`；
   - 实现 `NodeCard`、`MessageEnvelope`、签名验签、`GateService` 四态门禁状态机与基于 SQLite WAL 的 `DispatcherService` 投递账本。
2. **Phase 2 — Iroh P2P 高性能网络底座 (`native/dealer-iroh-engine` + `transport`)**：
   - 基于 Rust `iroh` 实现 `NodeId` 拨号、mDNS 局域网零配置自发现、跨网 QUIC 直连、`iroh-gossip` 千节点频道广播与 `NodeCard` 实时同步、`iroh-blobs` 多媒体/大文件流式传输。
3. **Phase 3 — 发送路由与接收执行全插件生态 (`emitter` + `router` + `plugins-*`)**：
   - 实现三级智能路由链（显式 ID + Capability Tag + 本地 Agent/LLM Judge 插件）；
   - 实现 `policy-dedup-cas`、持久化 `MailboxStore` 与 `WakeupRedriveService`（波次恢复 + Idle Gate + 单行指针 + 会话轮转）；
   - 实现一等 `executor-orca`、桌面 App、Terminal CLI 与 `executor-inbox`，并保留 `orca-spawn`、`orca-wave`、`agent-pty` 兼容别名。
4. **Phase 4 — CLI、`dealer` 配套 Skill 与 `alter-service` 真实场景迁移验证**：
   - 交付 `dealer` / `dealerd` CLI 与 `skills/the-dealer/SKILL.md`；
   - 在本机实跑双节点/多节点 P2P 自动发现、权限审批（`open` vs `approval_required`）、智能路由判断、大文件传输及自动唤醒 Orca 工作区端到端验收。


### Lark Human Copilot Mirror

`packages/plugins-lark-notifier` exports the first-class Kernel plugin
`lark-mirror` (`createLarkMirrorPlugin`). Gate remains the sole admission owner:
it emits `gate/pending-approval` only when adding a new pending item. The mirror
seeds existing approvals on activation and renders actionable human approval
knocks, observes mailbox arrivals, and mirrors local `emitter/sent` messages into
existing Lark threads. It never approves or dispatches work itself. Kernel effects
own notifier startup/shutdown, including cancellation of retries and commands.

One serialized notifier owns Lark delivery, bounded exponential retries, and
atomic `the-dealer-lark-notify/v1` state. Mailbox catch-up precedes outbound
mirroring, so a watched local loopback is not sent twice. Thread roots and
idempotency keys are shared across approval, mailbox, and outbound delivery;
deleted roots use a distinct fallback key. Pending event queues are in-memory,
not a durable outbound replay log. The local `notify` executor only owns OS
notification or file sinks, with no Lark webhook transport.

`notifyGateApprovals`, `mirrorOutboundThreads`, and `notifyWakeFences` default to true (`wakeFenceGraceMs` defaults to `60_000`). Default-mode
mailbox filtering applies the resolved topic's `notifyLark` policy to each
arrival. Compound topics and project topics with executors whose descriptors
set `interactiveAgent: true` default to silent. An eligible bound topic or
existing local thread can notify from a dynamically addressed mailbox. Wake-fence alerting observes `store.onWakeTarget` and `WakeupRedriveService.onTransition`
(skipping in-flight wakes via `isWakeInFlight` and preserving unfence transitions across
asynchronous sends), applies `notifyWakeFences`, explicit `mailboxes`, and `excludeMailboxes`
uniformly to both alerts and recovery replies (never gated by `acceptsDefaultItem`),
uses a single `.unref()` earliest-deadline timer for `wakeFenceGraceMs`, persists each
episode's stable notification identity in `activeWakeFences` before crossing the external
Lark boundary so retries and restarts reuse the exact idempotency key (preserving their
`threadRoots` across pruning and omitting the key when empty), and replies in-thread with
`[wake · unfenced]` once `deliveryInDoubt` clears. See
[request threading](request-threading.md) for filters and configuration.

### Automatic upgrades and restart

`dealer self-update` synchronizes the main checkout and repairs skill and binary symlinks. By default an invocation from a topic worktree uses `~/the-dealer` when that checkout exists. A confirmed mismatch from the serving daemon triggers a graceful restart from a usable checkout, even when Git is already up to date; if the daemon defers the drain, `auto-update.json` and `auto-update.log` record `status: 'restart_deferred'` and `restartedDaemon: false` instead of masking the drift as `complete`. An unresolved merge, rebase, or failed restoration leaves existing links and any serving daemon in place. An owner still starting gets time to serve the control socket. If it remains live and unready after that budget, self-update records a readiness timeout and exits with an error. An offline node stays stopped. The update report records the checkout fingerprint, the links synchronized and whether a restart completed. A daemon probe or restart failure is recorded in both update files with the original source status before the update lock is released and the CLI exits with an error. The update holds an owner-backed lock for the state directory through daemon reconciliation. Separate locks for the Git common directory and installation home serialize source and symlink updates across state directories. Top-level CLI commands and daemon startup check for local drift and run `self-update` in the background. A daemon fingerprint contributes to that check when it belongs to the live lock owner. Daemon startup also schedules the six-hour upstream check. Local drift bypasses the upstream cooldown with a minimum thirty-second interval between background launches.

`dealer node down` drains active work before shutdown, and `dealer node restart` combines that drain with startup. Pure read-only control commands (`isReadOnlyControlCommand`) bypass `activeMutatingControlRequests` so status/list queries never block `isIdleForRestart()` or `drainForStop()`. On macOS, `packages/cli/service.ts` is the single owner of native `launchd` LaunchAgent keepalive (`dealer service enable|status|disable|repair`): `enable` writes an atomic plist (`ai.sensebeing.the-dealer` for `~/.dealer`, or `ai.sensebeing.the-dealer.<hash12>` for custom `DEALER_STATE_DIR`) with `RunAtLoad=true`, `KeepAlive=true`, `ThrottleInterval=2`, `ExitTimeOut=20`, a stable Node binary path, canonical checkout `bin/dealerd.js`, curated `PATH`, and `DEALER_SUPERVISED=1`, draining any running unsupervised daemon before bootstrapping so duplicate processes never contend for `runtime.lock`. `service status` inspects the plist, `launchctl print` / `print-disabled`, and live lock/fingerprint custody read-only; `service repair` rewrites drifted or legacy plists and reconciles launchd; `service disable` disables the label override, boots out the job, stops any live daemon, and removes the plist so explicit shutdown persists across reboots. `dealer node up` and `ensureDaemonRunning` adopt a live daemon or kickstart a loaded LaunchAgent instead of launching a competing detached daemon. A drain that cannot quiesce leaves the daemon serving and reports `stopped:false` alongside `busy` blocker counts (`{ dispatches, wakeups, controlRequests }`), with `--force` as the explicit override: `--force` sends `SIGTERM` and, after re-verifying the same `instanceId`, escalates to `SIGKILL` if the target does not exit within 5 seconds, and `restartDaemon` fails explicitly instead of falling through to `launchDaemon` whenever the old incarnation is still running. A shutdown targets the lock-owner incarnation and carries that identity in the control request, so a supervisor-started replacement (for example `launchd` `KeepAlive`) rejects the command and counts as the target having stopped instead of a pending drain. The daemon's live `runtimeFingerprint` is composed from the code, linked-project manifests and code, and user plugins the process loaded. Mutable configuration values are excluded from the hash. The watcher detects external changes and triggers an idle-gated restart after active dispatches and control requests become idle. The watcher, its fingerprint debounce, the six-hour update timer and the idle/config hooks are registered with `runtime.onStopping`, which fires at the drain commit and at the entry of a direct `stop()`; they are unsubscribed before the kernel unloads the dispatcher, and `isIdleForRestart()` as well as the control-idle wake refuse to run once the runtime is stopping or draining. At teardown entry, `finishStop()` synchronously sets `draining = true` (so direct `SIGTERM` immediately answers `503` on `control.sock`), calls `OutboxRedriveService.quiesce()` and `WakeupRedriveService.quiesce()`, stops wakeups, calls `transport.dispose()` (destroying tracked sockets in both `PeerDirectoryService` heartbeats and `OutboxRedriveService`, and classifying closed-transport interruptions as offline/pending while preserving `beforeSend` vs `inDoubt`), unwinds `kernel.stop()`, and awaits `outboxRedrive.stop()` so interrupted deliveries settle back into outbox and mailbox before closing the control socket, mailbox, and lock. Readiness probes treat a draining predecessor's HTTP `503` as `not-ready` and wait for the replacement, while other control statuses, malformed responses and timeouts still surface. Supervisor custody is frozen at construction from `launchd` (`XPC_SERVICE_NAME`), `systemd` (`INVOCATION_ID`), or explicit `DEALER_SUPERVISED`, and is never inherited by a detached CLI launch (`DEALER_DETACHED_LAUNCH`); it is recorded in the fingerprint record, `status()` and `node down` responses. A supervised daemon hot-reloads by draining in process and exiting for its supervisor, and `node restart` or `self-update` waits up to twelve seconds for the supervisor's replacement (covering `launchd`'s default ten-second `ThrottleInterval`) before falling back to a detached launch.


### Stage 3: mailbox core and injected wakeup drivers

| Owner | Responsibilities | Dependencies and limits |
| --- | --- | --- |
| `packages/core-types` | Conversation mode vocabulary and normalization, shared contracts | No runtime state or I/O |
| `packages/mailbox/store.ts` | v2 durable mailbox ledger, mode/stream addressing, opaque `driverConfig`, bindingRevision CAS launch/deferral/completion fencing, atomic session pinning, delivered-thread rebinding and read-only queue and slot projections | Owns domain decisions. Its internal SQLite backend uses Node built-ins for row access and transaction boundaries. |
| `packages/mailbox/wakeup.ts` | Driver registry, event/timer redrive, pointer construction, claims, backoff, unknown-outcome fences, slot activity/readiness coordination and transition reporting | Uses generic subprocess error classification and injected drivers for host operations. |
| `packages/plugins-agent-host` | Declarative host descriptors, invocation/session policy, trust, host driver and host executors | Consumes the mailbox core and generic executor utilities; never imports CLI |
| `packages/plugins-orca` | Workspace, terminal, and native structured chat (`chat.ts`, `--surface chat`) operations, unified native queued wakeup delivery (`sendOrcaOrchestrationWakeup` / `sendOrcaChatMessage`), lifecycle quiescence guards (rotation, standing git sync, absent-terminal recovery), slot host readiness (`probeSlot`), session inference/transitions and retirement provenance, validated fresh/continuation launch commands, Orca drivers and executors | Consumes host launch conventions and mailbox primitives; never imports CLI |
| `packages/plugins-executor` | Inbox, notification and raw command/pipe executors, shared preparation/error classification | No host-specific plugin imports; session inference uses the injected redrive service |
| `packages/plugins-lark-notifier` | Lark configuration type/validation and notification delivery | CLI re-exports its configuration; the plugin never imports CLI |
| `packages/cli` | `HostPluginRegistry` assembly root and receiver configuration translation | Registers all wakeup drivers and supplies mode-only mailbox addressing |

`MailboxStore` imports v1 or v2 `mailbox.json` on the first writable open. The old
`mailbox.json.lock` serializes source reads, the SQLite import transaction and the archive.
The import preserves sequences, leases, threads, rotation counters and unknown-outcome fences.
Earlier `inbox.json` is a fallback migration source. After the commit, the store moves the
source to a `0400` `mailbox.json.v2-migrated` or `inbox.json.migrated` backup and syncs its
parent directory. A later writable open resumes an interrupted archive under the same lock.
Once cutover completes, either open mode rejects a recreated `mailbox.json`. Stop all
old-version binaries that can write the shared ledger before cutover. `dealer self-update`
drains the old daemon before launching its replacement. Configured passive v1 bindings
migrate to the `agent-host` driver with their original fields in opaque `driverConfig`.

SQLite WAL readers use snapshots. Writers use immediate transactions with
`synchronous=FULL` and update affected rows. Steady-state ledger operations use SQLite locking.
Message IDs are unique within a mailbox. The database and its WAL and shared-memory files have
`0600` permissions. The daemon and offline CLI close their owned connections on teardown.
Outbox reads continue to reuse validated file snapshots keyed by device, inode, size and
modification time.

Acknowledgements compact consumed history in the write transaction. Thread history is compacted
when custody ends or thread routes are maintained. The mailbox retains the 200 newest eligible
acknowledged items, 100 newest eligible inactive open one-way `wave.*` thread groups,
and up to 200 eligible inactive groups each for settled and confirmed replied threads.
An outbound reply requires its committed inbound loopback leg or a confirmed, terminal
outbox delivery for the same envelope. Failed, queued, provisional or missing evidence keeps
the route. Startup reconciliation can complete an existing route from a terminal reply
receipt and preserves the expiry of a compacted route.
The wave limit covers inbound-only groups and, when an outbox is available, outbound and same-node
loopback groups whose outbox records show confirmed terminal delivery or have already been
pruned. Compaction removes all directional records in a group together. Startup reconciliation
skips confirmed terminal one-way `wave.*` outbox history when no unacknowledged local mailbox
items remain, so it cannot recreate expired routes.
The CLI supplies the notifier's durable catch-up watermark when Lark is enabled. The mailbox
retains every acknowledgement above that watermark and every open question route. The outbox
preserves the latest non-superseded claim for each network and idempotency key, including its
original targets and replay receipts. It retains the 200 newest other eligible terminal items.
Active custody and unconfirmed deliveries remain in their ledgers. Both stores read the peer
ledger without taking its lock. The mailbox retains a route while the outbox could project it
again, and the outbox retains supersession evidence while an unsettled outbound route still
depends on it. Retained mailbox items keep their original signed envelope.

`dealer queue status [--mailbox <id>] [--all] [--json]` reads queue counts, active leases, wake
retry timing and fences through the daemon or directly from the same ledger. The default view
includes active mailboxes. `dealer node status` includes compact queue counts. Offline
`node status`, `queue status`, `inbox list`, `inbox check --peek`, and `thread list/show` open
SQLite read-only and skip scheduling a background update. When migration or archive recovery
is pending, `node status` sets `queues.migrationRequired` and the other commands direct the operator to start the daemon or
run a writable inbox command. An unused directory reports empty results. SQLite can create
WAL coordination files for a read-only connection to a checkpointed database.
Wake transition events report deferral reason changes, recovery, fences and disarm as single
JSON lines on stderr.

`dealer queue unfence (--mailbox <id> | --all) [--json]` clears wake fences through the
daemon or opens the ledger for writes when offline. It resets wake retry state and rearms
mailboxes that have queued items and no active lease. The result lists the cleared and rearmed
mailboxes and includes updated queue counts.

A driver persists `beginWakeDelivery` before an external boundary and settles only observed
sequences. Confirmed delivery may atomically pin its session mailbox and delivered thread routes;
mail arriving during delivery remains pending. Proven command non-starts, Orca send receipts
with `accepted: false`, and Orca top-level `ok: false` RPC errors carrying authoritative
`error.data.effectsApplied === false` back off as pre-effect refusals; `ok: false` errors
without `effectsApplied: false` (including mid-write races or older hosts) remain fenced
under `deliveryInDoubt`. Unknown outcomes remain fenced across mail arrivals, forced
flushes and restarts. An Orca pointer fence records the queued batch and binding that authorized
the send. A fresh claim or acknowledgement can clear it when the lease includes a recorded item
and the binding revision still matches. The same transaction pins any delivered session and its
threads. Launch and retirement fences and legacy fences without batch evidence require their own
settlement or explicit reconciliation. Pinning a session mailbox preserves its own fence and
retry state.
Root target terminals verify `tui-idle` readiness, an empty composer, and
the configured agent identity before pointer injection. When the target configures Antigravity
or Orca reports `agentIdentity: 'antigravity'`, rendered screens, final pre-send checks, and
nonempty stream previews require the `> ` composer prompt. Antigravity's official mode placeholders
count as an empty composer even when truncated with an ellipsis in a narrow terminal. For Codex
(`agentIdentity: 'codex'`), composer inspection prefers the bottom-most column-0 Unicode `› ` (U+203A) prompt
over any preceding ASCII `>` quote lines (ignoring indented `›` continuation lines inside multiline drafts),
strips only the validated trailing borderless footer block (at most one shortcut bar at the bottom and one
model/context status bar immediately above it) before checking for multiline drafts, and—symmetric with
Antigravity's mode-placeholder contract because Orca's plain-text screen surface lacks ANSI dim/style
metadata—exempts only the single non-task meta-placeholder `› Ask Codex to do anything` (complete or
ellipsis-truncated past `› Ask Codex to `). Task-like text (such as `Summarize recent commits` or
`Explain this codebase`) is intentionally never exempted and fails closed as an unsent draft.
Preflight checks consult `orca terminal read --screen` when the stream preview would block delivery
or shows a collapsed viewport for a recognized agent.
The final check uses the rendered screen and Orca's UI-only `draft` field, falling back to the stream preview only when the rendered screen is unavailable or unsupported.
When a rendered screen for a recognized agent lacks its composer prompt (`› ` or `> ` for Codex, `> ` otherwise) and every non-empty line is at most two characters wide (for example a `2×1` background PTY collapsed to `["?"]` or vertically wrapped to two columns), the check fails closed without bypassing composer verification or stealing focus and reports `Orca terminal viewport is collapsed (cannot verify composer; open the terminal in Orca to restore size)`.
Workspace readiness propagates bounded, specific deferral reasons for every failure path—including composer, writability, collapsed-viewport, root or child worktree agent state and `programStatus`, unverifiable terminal counts, missing connected terminal coverage, exclusive-terminal conflicts, incomplete inventories, and `tui-idle` timeouts—without collapsing them into an opaque catch-all message.
Workspace terminal selection and readiness use the same reuse candidates.
Bound terminal presence has three outcomes. A connected and
writable terminal is `live` and retains its composer gate. A matching terminal that is
disconnected or read-only is `unusable` and defers recovery with
`Terminal is disconnected or not writable`. A complete terminal list with
no matching handle or pane reports `absent`. Before recovering an absent binding or
resuming a session ID without a terminal binding, the driver requires settled workspace
inventories with no unverifiable terminals, no matching agent reporting `hasLivePty: true`,
and enough connected terminals to account for live PTYs. Once the census confirms these
conditions, a matching agent's stale activity state does not block recovery. Unattributed
active agents and descendant worktrees still gate recovery. Recovery defers
with `Bound terminal is still live` if the census finds a usable matching tab, including
a tab owned by another wake target. After checking
descendant worktrees, the driver checks the bound handle and pane again immediately before
creating a replacement. A reappearing tab defers creation and can receive the next wakeup
once it is writable. Orca pointer sends use `--wait-submit 15` to observe submission for up to
15 seconds. Observable providers must report `turn_started` for the receipt to confirm the wake.
An unverified observation keeps the existing fence in place. If the consumer clears the fence
while Orca waits for the receipt, the observation failure leaves that decision intact.
When an authorized caller on the same Orca terminal fills in its session or pane identity,
the ledger advances the pending delivery to the new binding revision and retains the original
revision for receipt settlement. A change to the caller's conversation invalidates the delivery
witness for the new binding. Session pinning merges against the destination's current identity
inside the settlement transaction, including identity recorded while Orca awaited the receipt.
Legacy `old-host` receipts retain compatibility.
Root workspace, rotation, terminal retirement and descendant checks require quiescent agents,
classified by the single owner `classifyOrcaAgentActivity`. Workspace inventory probes read
`orca worktree ps --limit 10000 --json` (omitting unused `--agent-wait` overhead).
Orca must report `state: 'done'` and `programStatus.state` must be `idle`, `done`, `error`, or absent,
except that stale observations older than the agent's completion timestamp (`doneAt = stateStartedAt ?? updatedAt`)
do not block readiness: `programStatus.state === 'working'` is treated as stale when `observedAt < doneAt`,
and `programStatus.state === 'blocked'` (or any other non-quiescent state) is treated as stale only when
`observedAt < doneAt - 5000` (a 5-second hook/PTY ordering guard). Fresh observations and records missing
timestamps fail closed with specific reasons such as `Agent blocked (programStatus=blocked:permission)` or
`Agent busy (programStatus=working)`. Non-excluded descendant worktrees also require complete
inventories and connected terminal coverage before the parent can proceed. Orca drivers create
independent tabs for rotation only after the retiring slot's own agent and child worktrees are quiescent. The
new wave starts a fresh conversation even if the retiring tab is read-only. All terminal creation
flows through the single fenced owner `launchFencedOrcaWorkspaceTerminal`, which persists a launch
fence witness (`pendingDelivery: { deliveryToken, launch: true, bindingRevision, originRevision }`
without `deliveredSequence`/`queuedItemIds`) so a consumer batch `check()`/`ack()` cannot
clear an unresolved terminal creation before its handle and rotation retirement commit, and captures
the launch snapshot's `retiredCompletedWaves` so rotation settlement preserves acknowledgements
committed while the launch was in flight. Default fresh sessions (`rotate`, `spawn-unbound`,
non-resume `recover-absent`, and default `orca-spawn`, admitted by `canUseNativeOrcaAgentLaunch`)
launch native tabs via `orca agent launch --agent <agent> --worktree <selector> --surface terminal --json`
(without `--prompt`), validating `result.outcome.kind === 'terminal'` and a non-empty
`result.outcome.handle` without falling back to `terminal create`: explicit `ok: false` refusals
without `operationId` defer cleanly, while failures with `operationId`, non-zero exits without
pre-effect refusal, or missing/invalid handles preserve `deliveryInDoubt`. Custom
`interactiveCommand` / `resumeCommand` configurations and `sessionId` continuations use
`terminal create --command`, and bare shells bootstrap via `terminal send`. Once `commitWakeLaunch` atomically persists the handle (clearing the launch fence while retaining `pendingWake: true`), 100% of freshly launched and reused terminals share the single native queued delivery primitive `sendOrcaOrchestrationWakeup`: `beginWakeDelivery(deliveredSequence, pinnedSession)` followed by `orca orchestration send --from dealer --to <handle|run:id> --type handoff --delivery queue --subject <subject> --body <pointer> [--retry-request <id>] --json` (validating `parsed.ok === true` and non-empty `result.messageId`, never falling back to `orca terminal send`), settling via `completeWakeDelivery` on confirmation, deferring or auto-recovering via `recover-absent` on pre-effect refusal (`CommandNotStartedError`, `effectsApplied === false`, `terminal_not_found`, `chat_not_found`, `no_active_sender_terminal`), or parking `deliveryInDoubt` + `pendingDelivery` on uncertain outcomes.
The driver then closes the retired terminal and keeps its handle reserved until the close is confirmed. Slot-scoped
checks first exclude subtrees attributed entirely by explicit sibling parent panes. Every worktree
in an excluded subtree must have a complete agent inventory and meet the terminal verifiability
check. When a subtree cannot prove its own quiescence and a sibling slot could own it, the probe
reads Orca's persisted creators once to resolve missing parent
panes or agentless worktrees through root sibling terminals or terminals in proven sibling-owned
descendant worktrees. Incomplete lineage inventory blocks readiness when that lookup is
required. If the bound pane vanishes, its agents and descendants still gate destructive lifecycle transitions and slot probes.
Rotation never resets or writes into a retained session.
Orca bindings may also opt into native structured chat (`surface: 'chat'` on `orca` / `orca-wave` / `orca-spawn`, via `packages/plugins-orca/chat.ts`) on the same single `orca-terminal` driver (`driverConfig` adds only `surface`, `orcaSessionId`, `retiredOrcaSessionId`, and `lastSendRequestId` with zero changes to `core-types` or `mailbox`). Native chat sessions launch via `orca agent launch --agent <agent> --worktree <selector> --surface chat --json` (without `--prompt` or `--focus`), fail closed if `outcome.kind !== 'structured'`, retry at most once in-stack via `--retry-launch <operationId>` or `--retry-request <requestId>`, deliver pointers directly via `orca agent send` (never `--now`, queueing behind active turns without blocking on busy chats or child worktrees), reserve `checkOrcaChatWorkspaceIdle` for rotation, exclusive standing git sync, absent-chat recovery, and `probeSlot()`, subscribe to turn completion via `orca agent wait <lastSendRequestId>`, pin rotating chat sessions to `chat:<orcaSessionId>` (capturing `ORCA_AGENT_SESSION_ID` in CLI callers), and record `retiredOrcaSessionId` on rotation without calling `orca terminal close`.
Standing wave worktrees can fast-forward to `origin/main` before a fresh tab launches. Git
checks cleanliness and local commits. The driver verifies the current binding, other workspace
claims and workspace-wide Orca activity before fetching and again before merging. Sync failures
are reported while delivery proceeds. Advisory slot probes share in-flight reads and reuse
completed worktree and terminal snapshots for up to 1.5 seconds and 1 second respectively.
Lifecycle transitions and retirement use fresh inventories. Orca mutations invalidate affected
advisory snapshots immediately.
An already-absent retired terminal settles the retirement, while a
deterministic Orca refusal (for example a pinned tab) parks the wake target in `deliveryInDoubt`
for operator reconciliation instead of retrying forever. Message queueing, turn isolation, and human draft protection are owned natively by Orca rather than PTY screen scraping. Unregistered drivers retain
pending obligations with an explicit retry error.
