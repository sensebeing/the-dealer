# the-dealer — P2P Agent Dispatcher & Collaboration Mesh

`the-dealer` 是一个去中心化、微内核插件驱动的跨机器、跨团队成员、跨 Agent 实时消息调度与协作网络。`CLAUDE.md` 软链指向本文件；任何 Agent 在本仓库内开发、排查或扩展插件前须遵守以下架构边界与工程质量契约。

---

## 1. 模块唯一职责与非职责边界（Single Owner）

每个核心模块只承担其唯一职责，禁止跨层揉杂或复制第二真源：

| 模块路径 | 唯一语义职责（Owner） | 非职责禁区（Forbidden） |
| :--- | :--- | :--- |
| [`packages/core-types/index.ts`](packages/core-types/index.ts) | 全部跨层接口契约、会话内控制帧唯一判定（`isSessionControlEnvelope`）、确定性 `canonicalJson`、`HKDF-SHA256` 网络密钥派生（`deriveNetworkKeys`）、`AES-256-GCM` 帧加解密（`sealNetworkFrame` / `unsealNetworkFrame`）与 Ed25519 签名验签 | 不持有任何运行时状态、I/O 或插件生命周期 |
| [`packages/process-lock/index.ts`](packages/process-lock/index.ts) | 崩溃可恢复 owner 文件（`runtime.lock` / `outbox.json.lock` / 迁移期间的 `mailbox.json.lock`）的唯一记录格式与存活判定：进程实例 token、容器身份，以及本进程当前持有的目录集（按 realpath 归一） | 不获取或释放具体锁，不决定锁粒度、重试与回收流程 |
| [`packages/fs-atomic/index.ts`](packages/fs-atomic/index.ts) | 文件持久化与互斥的唯一 owner：`tmp + fsync + rename + 父目录 fsync` 原子写入/复制、append-only 持久日志，以及持久化 store 和自动更新共用的崩溃可恢复目录锁获取与 stale-owner 回收 | 不持有业务状态、不解析消息、不决定何时写入或锁的语义粒度 |
| [`packages/kernel/index.ts`](packages/kernel/index.ts) | Cordis 风格微内核与生命周期引擎：依赖注入拓扑激活（`inject`）、逆序先停消费者再停提供者、LIFO `unwind()`、五种事件派发语义（`emit / parallel / serial / bail / waterfall`）与 `composeProfile` / `applyPatch` | 不包含任何 P2P 网络、路由、门禁或执行器业务逻辑 |
| [`packages/transport/index.ts`](packages/transport/index.ts) & [`native/dealer-iroh-engine`](native/dealer-iroh-engine/src/lib.rs) | 多网络并发挂载（`mountNetwork`）、基于 `swarmTopicId` 的加密发现信标、带 `requestNonce` 绑定的单播/多播/广播帧收发、流式 `BLAKE3` 校验的大文件分片传输（`shareFile` / `fetchBlobToPath`） | 不解析业务信封语义，不决定路由、门禁或执行 |
| [`packages/node/index.ts`](packages/node/index.ts) | 本机 Ed25519 身份私钥唯一真源（`privateKeyPem`）、按网络隔离的签名 `NodeCard` 周期发布（含可选自声明 `defaultForMember` 与 `updateNetworkDefaultForMember`）、仅携带可达远端名片的 `knownCards` Gossip、持久化每个 `(networkId, nodeId)` 的权威记录（活跃名片或已裁剪的 `(revision, signature)` 防回滚/防分裂见证）、只读 `isPeerReachable` 委派、`prunePeers` 裁剪、只读 Selector 解析（`ed25519:` / `member:` / `skill:` / `member@node` / `network/selector`；`member:` 在同网络内唯一优先命中 `defaultForMember` 且不按可达性回退非默认节点，多默认冲突抛 `AmbiguousDefaultMemberNodeError`）与接收侧只读判定 `resolveRemoteDefaultMemberForInbound`（校验同网络唯一远端 `defaultForMember` 与目标选择器） | 不直接管理底层 Socket 或执行入站任务 |
| [`packages/router/index.ts`](packages/router/index.ts) & [`packages/plugins-router/index.ts`](packages/plugins-router/index.ts) | 出站消息三级路由判定（Explicit Selector → Capability/Load 规则与匹配后可达优先选择，无可达匹配时保留离线候选供 outbox 排队 → `RouteJudgePlugin` 智能裁判），强制校验裁判返回的 `targetNodeIds` 必须属于当前网络可用候选集 | 不直接发送网络字节流，不把未认证文本拼入 Shell 命令 |
| [`packages/gate/index.ts`](packages/gate/index.ts) | 入站四态门禁（`open` / `approval_required` / `dnd` / `closed`）、按网络覆盖模式、非默认成员节点接收侧守卫（先于自定义规则/可信发送方/`open`/`approval_required`/`dnd` 对命中 `member:<self>` 且同网络存在唯一远端 `defaultForMember` 的入站信封返回 `MEMBER_DEFAULT_NODE_ELSEWHERE` 显式拒收，豁免 `drainDnd`、`closed`、会话内控制帧（`isSessionControlEnvelope`：`reply`/`settle` 及已锚定 `question`）、显式 `targetMailbox`/`replyToId` 与 `hasLocalThread` 本地线程（全新无目标 `question` 与普通消息对称受守卫保护））、优先级 `GateRulePlugin`、`gate-dnd.json` 持久化 DND 队列与可信发送方（`approve(--trust-sender)`、`listTrustedSenders` / `trustSender` / `untrustSender`、离线只读快照 `readTrustedSendersSnapshot` 与统一选择器解析 `parseTrustedSenderSelector`；可信发送方仅跳过 `approval_required`，不绕过 `dnd` / `closed`）与 `drainDnd()` 排空 | 不越过 `dispatcher` 直接调用外部执行器 |
| [`packages/dispatcher/index.ts`](packages/dispatcher/index.ts) & [`packages/plugins-policy/index.ts`](packages/plugins-policy/index.ts) | 持久化 DeliveryLedger、dedup CAS 策略、统一 dispatcher/inbound 事件与 idle/drain 门控，通过注册的 ExecutorPlugin 投递并签发 DeliveryReceipt | 不静默吞掉错误；未知外部副作用不盲目自动重放；宿主操作归对应 Ring-2 插件 |
| [`packages/plugins-agent-host/`](packages/plugins-agent-host/index.ts) | Ring-2 宿主插件唯一 owner：声明式 `AGENT_HOST_DESCRIPTORS`、Codex `app-server --stdio` JSON-RPC 2.0 协议（`runCodexAppServerTurn`，含 `threadSource: 'user'` 与新建线程 `thread/name/set`）、原生 Antigravity App 内置 Sidecar AF_UNIX 桥接（`antigravity-app.ts`：`installAntigravityAppSidecar` / `probeAntigravityAppSidecar` / `startAntigravityAppBridgeServer` / `runAntigravityAppTurn`，经 `ConversationService/CreateConversation`、`GetConversation` 与 `agentapi send-message --as-user` 驱动桌面会话，不依赖外部 `antigravity-app` CLI）、共享 `buildAgentHostConversationTitle`（含 `buildCodexThreadName` 别名）、`isAgentHostRotationDue`、`resolveAgentHostSessionLink`、`syncAgentHostTopicWakeTarget`、CLI/App 调用参数、别名与会话续接、`agy` CLI workspace trust、`agent-host` WakeupDriver 及向 `WakeupRedriveService` 异步交接的命名宿主 executor；共享 raw pipe 执行委托给 `plugins-executor` | 不决定核心 mailbox 状态，不依赖 CLI 或 Orca 插件 |
| [`packages/mailbox/store.ts`](packages/mailbox/store.ts) | 唯一持久化信箱账本（`the-dealer-mailbox/v2`，`mailbox.sqlite` WAL）：mode/stream 寻址、租约、opaque `driver/driverConfig`、`bindingRevision` CAS 启动/延迟/结算与拒绝围栏释放（`releaseRejectedWakeDelivery`）、按方向区分的 threads（含权威单次只读查询 `resolveLocalThread` 及其投影 `resolveThreadLocalMailbox` / `hasLocalThread`）、只读队列和槽位义务快照、原子 `pinSessionMailbox` / `completeWakeDelivery`、v1/v2 JSON 一次性迁移、事件唤醒 | 不解释 driver 配置、不选择宿主或执行器；唯一历史词汇例外为 v1 迁移中的一个 `agent-host` driver id |
| [`packages/mailbox/wakeup.ts`](packages/mailbox/wakeup.ts) | 宿主无关 `WakeupRedriveService`：WakeupDriver 注册/注销、事件与定时重驱、指针生成、coalescing/backoff、未知外部副作用 fence 与 revision 校验重驱；汇总槽位活动与就绪状态，通过 driver 探测宿主与调用外部投递 | 不包含宿主或 Orca 词汇，不探测终端，不启动外部命令；driver 由 CLI 组合根注入 |
| [`packages/plugins-executor/`](packages/plugins-executor/index.ts) & [`packages/plugins-lark-notifier/`](packages/plugins-lark-notifier/index.ts) | 宿主无关 inbox/notify/raw agent-pty、共享外部副作用工具；Lark 插件持有 `LarkNotifyConfig` 与验证器（CLI 仅重导出） | 不反向依赖 CLI；通用 executor 不依赖宿主插件 |
| [`packages/subprocess/index.ts`](packages/subprocess/index.ts) | 零内部依赖的 OS 子进程与 PATH 工具唯一 owner：`CommandRequest` / `CommandRunner`、`StdioChildProcess` / `StdioProcessRequest` / `StdioProcessSpawner` / `spawnStdioProcess`、`CommandNotStartedError`、`runCommand`（`shell: false`）、`checkedCommand`、`findExecutable` 与 `singleLine` | 不持有业务状态、不决定执行策略、不依赖任何其他内部包 |
| [`packages/plugins-orca/`](packages/plugins-orca/index.ts) | Ring-2 Orca 插件唯一 owner：workspace/worktree/terminal CLI（含单一 `setOrcaWorkspaceMetadata` 元数据写入口及 `orca-spawn` 可选 `payload.workspaceDisplayName`：单行 `<= 80` 字符、首次唤醒前单次锁定 `--display-name` 并清除 `driverConfig.workspaceDisplayName` 以免覆写后续手动改名）、统一 Orca 原生排队投递原语 `sendOrcaOrchestrationWakeup`（`orca orchestration send --from dealer --to <term_handle|run:id> --type handoff --delivery queue`，`--retry-request` 幂等重放，绝不回退 `orca terminal send`）、原生结构化 Chat CLI（[`chat.ts`](packages/plugins-orca/chat.ts)：`surface: 'chat'`、`orca agent launch --surface chat`、`agent list/show/send/wait`、`chat:<orcaSessionId>` 与 `ORCA_AGENT_SESSION_ID` 反向线程固定）、原生 Orca Bot 适配层（[`bot.ts`](packages/plugins-orca/bot.ts)：`targetBot` 权威解析 `bot list` + `worktree ps` + `bot chats`、`mode: 'fixed'` 动态追随 owner Home Chat、`mode: 'wave'` 子 Chat 启动/命名/`bot chats close` 自动回收与 `chat:<id>` 延迟重开 `bot chats open`，跳过非 Git `folder:` 目录同步，绝不读取远端 `payload.targetBot`）、破坏性生命周期静止门禁（轮转、standing worktree git sync、`recover-absent`）与槽位宿主就绪探测（`probeSlot`）、命名、rotation policy、`orca-terminal`/`orca-run` WakeupDriver、Orca executors 与固定工作区/Bot wave 并发槽位池选择（`maxConcurrency` `1..16`）、session mailbox 推断/绑定、sessionId/paneKey 转换、retiredSessionId/retiredOrcaSessionId 退休来源、fresh interactiveCommand / 模板 resumeCommand 验证 | 不持有独立信箱账本，不依赖 CLI；持久化 fence 与原子 session pinning 委托给 MailboxStore |
| [`packages/emitter/index.ts`](packages/emitter/index.ts) & [`packages/plugins-source/index.ts`](packages/plugins-source/index.ts) | 出站消息制备（`emitter/prepare` waterfall）、附件自动 `shareFile`、Ed25519 信封签名、回执签名校验，以及外部事件源（`webhook` / `poll-watermark` / `script`）生命周期托管 | 不允许 `emitter/prepare` 钩子篡改发送方身份或所属 `networkId` |
| [`packages/cli/`](packages/cli/index.ts) & [`bin/`](bin/dealer.js) | 内置 Profile（`personal-dev` / `dedicated-worker` / `headless-relay` 及宿主预设 `orca-dev` / `codex-dev` / `claude-dev` / `antigravity-dev`）、声明式 JSON/YAML Patch 解析与 `topicBindings` 四级路由（精确复合键 → 基础流复合键 → 精确主题 → `'*'` 通用兜底，会话内控制帧 [`isSessionControlEnvelope`：`reply`/`settle` 与已锚定 `question`] 及显式/线程邮箱不被兜底劫持，全新无目标 `dealer ask` 按新入站线程走 `topicBindings` 含 `'*'` 与并发槽位池；固定 Orca `wave` 绑定支持可选 `maxConcurrency` `1..16` 并发槽位池继承与同步；Orca 绑定支持可选 `surface: 'terminal' | 'chat'`；`setup binding-preset`/`apply-preset` 默认生成 `'*'` → `stream:inbox`，支持 `--surface chat|terminal`、`--target-bot <name>`（`--host orca` 下自动 `surface: 'chat'` 并省略 `autoCreateWorkspace`）、`--rotate-after-waves` / `--rotate-after-ms` / `--max-concurrency` 且 `--host antigravity-app` 非 `inbox-only` 自动安装启用 Sidecar）、按网络管理 `defaultForMember`（`network mount --default-for-member` / `network default <net> [on|off]`）、OS 原生自动保活服务唯一 owner（[`packages/cli/service.ts`](packages/cli/service.ts)：macOS `launchd` LaunchAgent `dealer service <enable|status|disable|repair>`，涵盖登录自启、意外退出自动恢复、主动停用卸载与已有安装无重复进程补配）、独占状态目录 `DealerNodeRuntime`（`0700` 目录 + `runtime.lock` + `0600` 私钥与 Unix Control Socket）、`HostPluginRegistry` 组合根及 `dealer` / `dealerd` / `antigravity-app-bridge.js` CLI 入口 | 不在 CLI 层重新实现核心服务已有协议或绕过门禁/签名校验 |

---

## 四层依赖契约

`.guard/config.json` 的 `topology.layers` 是依赖层级上限，`enforce_module_dependencies: true` 同时要求每条实际模块依赖显式声明；同层并不意味着可任意互相依赖。模块文档根为 `packages` / `native`，全局架构文档为本文件、`docs/architecture.md`、`docs/plugin-guide.md`。

| Layer | Modules | Allowed dependency layers |
| --- | --- | --- |
| foundation | `core-types`, `process-lock`, `fs-atomic`, `subprocess`, `kernel`, `native/dealer-iroh-engine` | foundation |
| core | `transport`, `node`, `router`, `gate`, `dispatcher`, `emitter`, `mailbox` | foundation, core |
| plugin | `plugins-policy`, `plugins-router`, `plugins-source`, `plugins-executor`, `plugins-agent-host`, `plugins-orca`, `plugins-lark-notifier` | foundation, core, plugin |
| cli | `cli`, public export facade `packages/index.ts` | foundation, core, plugin, cli |

`packages/cli/registry.ts` 的 `HostPluginRegistry` 负责内置 executor/policy 描述符组合与宿主绑定适配；`BUILTIN_EXECUTORS` 从默认注册表派生。Orca 绑定校验、wake target 同步和已交付 session pinning 由 `plugins-orca` hooks 提供，宿主名和 setup 映射来自 `AGENT_HOST_DESCRIPTORS`。`dispatcher` 唯一持有活跃 executor/policy 注册；CLI 注入的统一包装为每个 executor（含外部插件）下载附件并提供 `payload.localAttachments`。全部插件加载后核对 enabled executor/policy，缺失时启动失败。

`plugins-lark-notifier` 的 `lark-mirror` 插件通过 Kernel service 暴露 notifier，`ctx.effect` 管理启动与停止；runtime 仅有只读 service getter。绑定仅在 `metadata` 中接受开放的非空字符串注解；顶层字段严格校验，仅显式保留旧 `assignee` 字符串兼容字段且不参与核心路由决策。`WakeupRedriveService` 只使用注入的 `WakeupDriver`，不解释宿主配置。外部插件通过 `context.runtime.probeSlot(mailboxId)` 读取槽位活动与就绪状态。

## 2. Engineering Quality Policy

本仓库接入 `the-guard` 架构拓扑检查与合入前独立 Agent 审查门禁（`guard check` / `guard review`）。本仓库使用 GitHub PR 模式（`review.integration_mode=github-pr`）：变更须提交在功能分支上并推送到 `origin`，用 `gh pr create` 创建 GitHub PR，以 `guard review --repo-root . --github-pr sensebeing/the-dealer#<number>` 发布独立审查（由 `the-guard-reviewer[bot]` 署名），再用 `gh pr merge` 合入；不得直接推送 `main`，本地 `pre-push` 钩子会拒绝此类推送。除下方 `the-guard-policy/v1` 规则外，密码学与命令执行边界须始终满足：
- 不同 Network 通过 HKDF 派生的 AEAD 密钥与 Header AAD 严格隔离；
- 执行外部命令统一使用 `shell: false` 参数数组或严格单引号转义，绝不拼接未认证文本；
- `orca-spawn` 创建工作区必须显式指定层级策略（`--no-parent` 或 `--parent-worktree`），`projectId` 仅通过接收端 `projectRoots`（`config.projects`）解析，忽略发送端路径；
- 状态目录与控制 Socket 保持 `0700` / `0600` 权限与 `runtime.lock` 独占锁。
- 切换到 `mailbox.sqlite` 前停用该状态目录的旧版写入进程。通过 `dealer self-update` 升级时，先排空旧守护进程再启动新版本。可写打开持旧 `mailbox.json.lock` 导入和归档，SQLite 写连接保持 WAL 和 `synchronous=FULL`。纯观察 CLI 使用只读连接并报告待迁移状态。

<!-- the-guard-policy:start -->
```yaml
schema: the-guard-policy/v1
rules:
  - id: guard.architecture-simplicity
    severity: block
    scope: [backend, frontend, api, schema, shared, tool, skill, prompt, test]
    summary: Every responsibility, business state, and write decision has one explicit owner.
    details: docs/standards/rules/architecture-simplicity.md
    checker: static-plus-review
  - id: guard.single-source-of-truth
    severity: block
    scope: [backend, frontend, api, schema, shared, tool, skill, prompt, test]
    summary: Each business rule, state, vocabulary, classification and filter has one executable owner.
    details: docs/standards/rules/single-source-of-truth.md
    checker: static-plus-review
  - id: guard.service-boundaries
    severity: block
    scope: [backend, frontend, api, schema, shared, tool, skill, prompt, test]
    summary: Modules perform only the responsibilities and decisions declared in their owner documentation.
    details: docs/standards/rules/service-boundaries.md
    checker: static-plus-review
  - id: guard.code-organization
    severity: block
    scope: [backend, frontend, api, schema, shared, tool, skill, prompt, test]
    summary: Modules, files, classes and methods have clear cohesive responsibilities and names.
    details: docs/standards/rules/code-organization.md
    checker: static-plus-review
  - id: guard.event-driven-execution
    severity: block
    scope: [backend, tool, skill, prompt]
    summary: Real events or messages from the authoritative owner drive execution, watermark queues, and idle-gated wakeups.
    details: docs/standards/rules/event-driven-execution.md
    checker: static-plus-review
  - id: guard.no-silent-fallback
    severity: block
    scope: [backend, api, schema, skill, prompt, tool]
    summary: Never fabricate facts or mask cryptographic, transport, or subprocess failures behind silent fallbacks.
    details: docs/standards/rules/no-silent-fallback.md
    checker: static-plus-review
  - id: guard.process-adjunct-not-truth
    severity: block
    scope: [backend, api, schema, tool, skill, prompt, test]
    summary: Process metadata is not business truth; recovery and continuation rely on durable mailbox obligations and safe retryability.
    details: docs/standards/rules/process-adjunct-not-truth.md
    checker: static-plus-review
  - id: guard.agent-skill-prompt
    severity: block
    scope: [skill, prompt, tool]
    summary: Skills, prompts, CLI contracts, and runtime gates stay symmetric without duplicating state machines.
    details: docs/standards/rules/agent-skill-prompt.md
    checker: static-plus-review
  - id: guard.test-case-quality
    severity: block
    scope: [test, backend, tool]
    summary: Resident tests protect core invariants and observable behavior across crypto, P2P, mailbox recovery, and daemon round trips.
    details: docs/standards/rules/test-case-quality.md
    checker: static-plus-review
```
<!-- the-guard-policy:end -->

---

## 3. 开发、验证与文档索引

`dealer node down` drains and stops the daemon, while `dealer node restart` performs the same drain before starting a fresh process; a drain that cannot quiesce leaves the daemon serving and reports `stopped:false` with `busy` blocker counts (`{ dispatches, wakeups, controlRequests }`), with `--force` as the explicit override (escalating a verified `instanceId` from `SIGTERM` to `SIGKILL`, and `restartDaemon` never falls through to `launchDaemon` while the old incarnation is still running). Pure read-only control commands (`isReadOnlyControlCommand`) are exempt from `activeMutatingControlRequests` so status/list polling never blocks drain or `isIdleForRestart()`. On macOS, `dealer service enable` installs and bootstraps a native `launchd` LaunchAgent (`ai.sensebeing.the-dealer` for `~/.dealer`, or a deterministic per-`stateDir` label) with `RunAtLoad=true`, `KeepAlive=true`, `ThrottleInterval=2`, `ExitTimeOut=20`, stable Node/checkout paths, and `DEALER_SUPERVISED=1`, safely draining any running detached daemon first so duplicate processes never compete for `runtime.lock`; `dealer service status` inspects plist, `launchctl`, and live daemon custody read-only, `dealer service repair` rewrites drifted/legacy plists and reconciles launchd, and `dealer service disable` disables, boots out, stops the daemon, and removes the plist so explicit stop persists across reboots. `dealer node up` adopts an already-live daemon or kickstarts a loaded `launchd` service instead of spawning a competing detached process. A shutdown targets the lock-owner incarnation and carries that identity in the control request, so a supervisor-started replacement (for example `launchd` `KeepAlive`) rejects the command and counts as the target having stopped instead of a pending drain. The daemon registers its filesystem watchers, fingerprint debounce, six-hour update timer and idle/config hooks with `runtime.onStopping`, so the drain commit (or a direct `stop()`) unsubscribes them before the kernel unloads the dispatcher; `finishStop()` synchronously sets `draining = true`, quiesces `OutboxRedriveService` and `WakeupRedriveService`, stops wakeups, disposes `transport` (`transport.dispose()` interrupts hung sockets in both `PeerDirectoryService` heartbeats and `OutboxRedriveService`, classifying closed-transport errors as offline/pending without false `localFailure`), unwinds `kernel.stop()`, and awaits `outboxRedrive.stop()` so outbox obligations settle cleanly before closing the control socket, mailbox, and lock; `isIdleForRestart()` and the control-idle wake also refuse to run once the runtime is stopping or draining. Supervisor custody is decided once from the environment (`launchd` `XPC_SERVICE_NAME`, `systemd` `INVOCATION_ID`, or explicit `DEALER_SUPERVISED`, never a detached CLI launch), recorded in the fingerprint record and `node down` responses, and a supervised daemon hot-reloads by draining in process and exiting for its supervisor; `node restart` and `self-update` then wait up to 12 seconds for that supervisor's replacement before falling back to a detached launch. Readiness probes treat a draining predecessor's HTTP `503` as `not-ready` and wait for the replacement, while every other control status still surfaces as a failure. `dealer self-update` updates the main checkout, repairs skill and binary links, and records the checkout's `runtimeFingerprint`. Its CLI probes the serving daemon and uses the same graceful restart when the fingerprints differ, persisting `status: 'restart_deferred'` (`restartedDaemon: false`) whenever the restart is deferred instead of reporting `'complete'`. The daemon reports the fingerprint it loaded and watches for disk changes, triggering an idle-gated restart that preserves in-flight dispatches. Top-level CLI commands and daemon startup can schedule a background update when the checkout or daemon fingerprint has drifted.

- **运行环境**：Node.js `>=22.15.0`（原生支持 `--experimental-strip-types` 直接运行 `.ts`，无需编译构建步骤；零外部 npm 依赖）。可选 Rust 原生引擎源码位于 [`native/dealer-iroh-engine/`](native/dealer-iroh-engine/Cargo.toml)。
- **测试与架构门禁命令**：
  ```bash
  npm test
  guard check --base origin/main
  guard review
  ```
- **CLI 本地运行**：
  ```bash
  ./bin/dealer.js node status --json
  ./bin/dealer.js queue status --all --json
  ```
- **核心设计文档与扩展指南**：
  - 架构设计真源：[`docs/architecture.md`](docs/architecture.md)
  - 线协议与加密帧规范：[`docs/wire-protocol.md`](docs/wire-protocol.md)
  - 插件开发指南：[`docs/plugin-guide.md`](docs/plugin-guide.md)
  - Agent 操作 Skill：[`skills/the-dealer/SKILL.md`](skills/the-dealer/SKILL.md)

### 统一内置技能与参考指引

- 唯一常驻技能与日常操作：[`skills/the-dealer/SKILL.md`](skills/the-dealer/SKILL.md)，发送、回复、收件箱租约和结算，并按需路由至下方参考文档。
- 接入向导：[`references/setup.md`](skills/the-dealer/references/setup.md)（含 [`agent-app-matrix.md`](skills/the-dealer/references/agent-app-matrix.md)），按环境探测、网络选择、同机编排、跨机提示词、同事宿主绑定五步配置。
- 扩展指南：[`references/extend.md`](skills/the-dealer/references/extend.md)，个人 Patch、项目插件与团队 Topic/路由/门禁。
- 只读接入命令：`dealer setup probe --root <repo> --json`、`dealer setup invite-prompt --network <id> --json`、`dealer setup binding-preset --host <host> --mode <spawn|fixed|inbox-only> --json`。预设生成不会自动写配置或开启执行；邀请包含共享密钥，不得提交入库。
