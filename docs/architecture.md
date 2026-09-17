# 系統架構

本文件說明 mesh-node-mcp 的技術選型、系統架構與專案結構。功能範圍請參考 [requirements.md](requirements.md)。

---

## 1. 概觀

mesh-node-mcp 是一個以容器形式發佈的常駐服務，透過 USB/Serial 或 TCP 同時連接多個 Meshtastic 節點（閘道節點），並以 MCP（Model Context Protocol）作為唯一對外介面，供 AI Agent 查詢與管理節點。

```
 AI Agent ──MCP (Streamable HTTP + Bearer token)──┐
                                                  │
 ┌────────────────────── mesh-node-mcp 容器 ──────┼───────────────────┐
 │                                                ▼                   │
 │  mcp/        MCP server、工具定義、參數與回傳格式                   │
 │                                                │                   │
 │  services/   核心邏輯 ◄── safety/（政策、確認、速率限制、遮蔽）     │
 │                                                │                   │
 │  gateway/    GatewayManager ─┬─ GatewayWorker (thread) ─ SDK ──────┼── Serial ── 節點 A
 │                              ├─ GatewayWorker (thread) ─ SDK ──────┼── TCP ───── 節點 B
 │                              └─ GatewayWorker (thread) ─ SDK ──────┼── TCP ───── 節點 C
 │                                                                    │
 │  storage/    SQLite（/data）                                       │
 └────────────────────────────────────────────────────────────────────┘
```

## 2. 技術選型

| 項目 | 選擇 | 說明 |
|---|---|---|
| 語言 | Python 3.13 | `meshtastic` SDK 僅提供 Python 版本，支援範圍為 >=3.9, <3.15 |
| 套件管理 | uv、`pyproject.toml`、`uv.lock` | 依賴版本鎖定，容器建置可重現 |
| Meshtastic | `meshtastic` Python SDK | 直接使用 `SerialInterface`、`TCPInterface`、`Node`，不包裝 CLI |
| MCP | 官方 `mcp` Python SDK 2.x（MIT） | 使用 `MCPServer`；支援 MCP 2026-07-28 協定版本，並相容 2025 年各版本的 client |
| HTTP | `mcp` 內建的 Starlette 與 uvicorn | 傳輸層為 Streamable HTTP |
| 認證 | 自行實作的 ASGI middleware | 靜態 Bearer token，可設定多組並命名 |
| 設定 | YAML + pydantic v2 | 啟動時驗證，錯誤訊息指出欄位位置 |
| 儲存 | SQLite（標準函式庫 `sqlite3`） | 依序套用的遷移腳本，定義於 `storage/migrations.py` |
| Serial 偵測 | `pyserial` `serial.tools.list_ports` | 搭配內建 USB VID/PID 對照表 |
| 網段掃描 | `asyncio` + `ipaddress` | 不依賴外部掃描工具 |
| 日誌 | 標準函式庫 `logging` | 輸出至 stdout，可選 JSON 格式 |
| 測試 | pytest、anyio | 以假 interface 進行單元測試；以 meshtasticd 進行整合測試 |
| 程式碼品質 | ruff、pyright | |
| 容器 | `python:3.13-slim` 多階段建置 | 非 root 執行 |
| CI/CD | GitHub Actions、docker buildx、GHCR | 發佈 amd64 與 arm64 映像檔 |

`mcp` 依賴範圍設為 `>=2.2,<3`。

## 3. MCP 協定版本的設計影響

MCP 2026-07-28 協定版本改為無狀態設計，對本專案有以下影響：

| 協定特性 | 本專案的對應設計 |
|---|---|
| 移除協定層 session 與 `Mcp-Session-Id`，跨呼叫狀態需由 server 產生 handle，並作為一般工具參數傳遞 | 兩段式確認碼（S-2）、非同步工作 job id（C-7）皆以工具參數傳遞，不依賴連線或 session |
| 每個請求獨立攜帶協定版本與 client 能力 | 服務不保存 client 連線狀態，可隨時重啟 |
| Sampling、Roots、Logging 列為 deprecated | 不使用；日誌輸出至 stdout |
| `tools/list` 應以固定順序回傳 | 工具註冊順序固定 |
| Multi Round-Trip Requests（elicitation） | 不作為高風險操作確認的唯一機制，因為並非所有 client 都支援；以確認碼為主 |
| tasks 改為官方擴充（`io.modelcontextprotocol/tasks`） | C-7 非同步工作優先評估採用此擴充，client 支援不足時退回 job id 查詢工具 |
| Streamable HTTP 請求本文上限 4 MiB | 工具參數皆為小型資料，不受影響 |

## 4. 閘道節點連線模型

### 4-1 SDK 特性

- 每個 interface 內部有自己的讀取執行緒，呼叫端為同步阻塞式 API。
- 建立 interface 時會阻塞，直到節點設定與 NodeDB 同步完成（最多 30 秒）。連線後 NodeDB 中每個節點都會觸發一次 `meshtastic.node.updated` 事件。
- `TCPInterface` 建立 socket 時沒有逾時；主機不可達時會阻塞到作業系統預設逾時（一分鐘以上）。
- `TCPInterface` 讀寫失敗時會自行重連一次，失敗後發出 `meshtastic.connection.lost`。主動呼叫 `close()` 時也會發出此事件。
- 事件透過 `pypubsub` 全域發佈者送出，所有 interface 共用同一組 topic，回呼參數中帶有來源 `interface`。
- 所有 interface 的 pubsub 回呼都在 SDK 模組層級的單一 `publishingThread` 上依序執行；任何一個回呼阻塞，都會延遲所有閘道節點的事件。

### 4-2 韌體 TCP API 行為

- 前一條 TCP 連線剛關閉時立即建立的新連線，會在握手期間被韌體重置，導致等待設定逾時。實測間隔 1 秒以上即可正常連線。
- 因此不另外以 socket 探測主機是否可達（探測連線本身會使緊接著的正式連線失敗），改以 `TCPInterface` 子類別覆寫 `myConnect`，在同一條連線上設定連線逾時（5 秒）。
- 重連等待時間最短 2 秒。

### 4-3 GatewayWorker

每個閘道節點對應一個 `GatewayWorker`，擁有一條專屬執行緒與一個工作佇列：

- interface 的建立、呼叫與關閉，全部在該執行緒內執行。
- async 端以 `submit(job)` 投遞工作，取得 `asyncio.Future`；工作完成後以 `loop.call_soon_threadsafe` 回填結果。
- 同一閘道節點的工作依序執行（C-5）；不同閘道節點各自獨立，互不阻塞。
- async 端對每個工作設定 timeout。工作超過硬性上限仍未結束時，視為連線異常：關閉 interface 以解除阻塞，並交由 GatewayManager 重新連線。

### 4-4 EventBridge

- 服務啟動時對 pubsub topic 訂閱一次（`meshtastic.receive`、`meshtastic.connection.established`、`meshtastic.connection.lost`、`meshtastic.node.updated`）。
- 回呼依 `interface` 物件查表，找出對應的閘道節點，再轉交 asyncio 事件迴圈。
- 回呼內只做分派，不做耗時處理，以免阻塞共用的 `publishingThread`。

### 4-5 GatewayManager

- 啟動時載入設定檔中的固定節點與資料庫中的動態節點，分別建立 worker。
- 斷線時以指數退避重連（2、4、8 秒，上限 60 秒，加入隨機抖動），並記錄連線狀態：`connecting`、`connected`、`disconnected`、`stopped`。
- 收到 `connection.lost` 時捨棄舊 interface 並建立新的 interface。關閉 interface 前先自 EventBridge 取消註冊，使 `close()` 發出的事件被忽略。
- interface 建立後立即註冊至 EventBridge 並確認仍為連線狀態，避免遺漏設定期間發生的斷線。
- 唯讀與連線狀態分開表示。`read_only_reasons` 可能包含：`global`（全域設定）、`gateway_config`（閘道節點設定）、`firmware_unsupported`（低於 2.7.15，C-8）、`firmware_unknown`（無法判定版本）。
- 連線完成後讀取節點編號（node num）：若與其他已連線閘道節點重複（例如同一顆節點同時以 Serial 與 TCP 加入），拒絕後加入者。
- 同一序列埠路徑不可被兩個閘道節點使用；探索工具（DSC-2）也不可對使用中的序列埠握手。

### 4-6 多閘道節點的資源考量

- 每個閘道節點包含一條 worker 執行緒與一條 SDK 讀取執行緒，並在記憶體中保存該節點的 NodeDB。
- 規劃規模為單一容器數個至數十個閘道節點。

## 5. 安全層

安全檢查集中在 `services` 層與工具註冊時執行，MCP 工具層不直接呼叫 `gateway`，以確保所有入口都經過相同的檢查。

### 5-1 風險等級

每個工具在 `ToolSpec` 宣告風險等級，註冊時據此設定 MCP tool annotations，並檢查工具說明中含有對應的風險文字。

| 等級 | 範圍 | annotations | 行為 |
|---|---|---|---|
| `read` | 讀取狀態 | `readOnlyHint` | 不受唯讀限制 |
| `write` | 變更節點狀態或在 mesh 上發送 | `destructiveHint: false` | 唯讀閘道節點拒絕 |
| `dangerous` | 可能使節點脫離 mesh 或遺失資料（重新開機、恢復原廠設定、radio 或金鑰變更） | `destructiveHint: true` | 另需兩段式確認 |

### 5-2 營運者政策

- `safety.disabled_tools` 列出的工具不註冊，Agent 看不到；名稱不存在時，啟動與 `check-config` 皆回報設定錯誤。
- `safety.read_only` 為真時只註冊 `read` 工具。
- 閘道節點層級的唯讀（設定或韌體版本）無法在註冊時判斷，於工具執行時拒絕（錯誤代碼 `read_only`）。

### 5-3 變更流程

變更節點的工具一律經過 `OperationRunner`，依序執行：

1. 查詢閘道節點，唯讀則拒絕。
2. 讀取目前值並計算變更（`safety/diff.py`），只列出實際不同的欄位，回傳「目前值 → 新值」。
3. 沒有任何變更時回傳 `no_change`，不執行也不記錄稽核。
4. `dangerous` 操作：未帶確認碼時只回傳預覽、確認碼與有效秒數（`confirmation_required`），不做任何變更；帶確認碼時驗證後才執行。
5. 執行並寫入稽核紀錄（成功、失敗或被拒絕）。

確認碼（`safety/confirmation.py`）：

- 綁定 token 名稱、操作名稱、閘道節點與參數雜湊（參數順序不影響雜湊）。
- 時效預設 120 秒（`safety.confirmation_ttl_seconds`），只能使用一次；驗證不符時該確認碼同時作廢。
- 存於記憶體，服務重新啟動後失效。
- 依 MCP 無狀態設計，確認碼以一般工具參數傳遞；預覽以正常結果回傳（非錯誤），`next_step` 指示 Agent 先向使用者展示並取得同意。

### 5-4 其他元件

| 元件 | 職責 |
|---|---|
| `safety/policy.py` | 唯讀檢查與原因說明 |
| `safety/rate_limit.py` | 以閘道節點為單位的 token bucket，限制會送上 mesh 的操作；參數格式錯誤等在發送前即被拒絕的請求不消耗額度 |
| `safety/redaction.py` | 回傳前遮蔽私鑰、Wi-Fi 密碼、MQTT 密碼 |

## 6. 資料儲存

SQLite 資料庫位於 `/data/mesh-node-mcp.db`（WAL 模式）。服務共用單一連線，以鎖序列化存取，並在 worker 執行緒中執行，避免阻塞事件迴圈。啟動時依序套用尚未執行的遷移；若資料庫版本比目前程式新，拒絕啟動，不做修改。

| 資料表 | 內容 |
|---|---|
| `schema_version` | 遷移版本 |
| `messages` | 收到與送出的文字訊息，依保留天數定期清除（每 6 小時） |
| `audit_log` | 稽核紀錄 |
| `gateways` | 透過 MCP 動態新增的閘道節點（C-3） |
| `favorite_snapshots` | 遠端節點最愛清單影子資料（F-35） |

### 6-1 訊息

- 所有閘道節點收到的 `meshtastic.receive.text` 事件由 `MessageRecorder` 經記憶體佇列寫入資料庫，事件回呼不直接存取資料庫。
- 節點在 client 重新連線時會重送暫存的訊息；以（閘道節點、發送節點、封包 id）的唯一索引去除重複。
- 收到訊息的時間採用服務收到事件的時間，不採用封包的 `rxTime`。`rxTime` 來自節點時鐘，實測可能落後數秒，未校時的節點甚至為 0；與送出訊息使用的服務時鐘混用會使排序錯亂。代價是服務停機期間節點暫存、重新連線後才收到的訊息，時間會記為服務收到的時刻。
- 發送訊息時固定要求 ACK（`wantAck`），由韌體負責重送。`AckTracker` 監聽 `meshtastic.receive.routing` 事件，依 `requestId` 對應送出的封包，並短暫保留結果，避免 ACK 早於等待開始而遺失。
- 送達狀態：閘道節點自身回報的無錯誤 routing 表示已聽到鄰居轉發（`relayed`）；來自目的節點的 routing 表示已送達（`delivered`）；帶有錯誤原因者為 `failed`；逾時未收到為 `no_ack`。廣播訊息以 `relayed` 為最終狀態。
- 訊息文字上限為 200 bytes（UTF-8）。

### 6-2 診斷請求

- `telemetry_request` 與 `traceroute` 不使用 SDK 的 `sendTelemetry`、`sendTraceRoute`（兩者會阻塞等待並將結果印到標準輸出），改以 `sendData` 送出 `wantResponse` 請求，由 `ResponseTracker` 依 `requestId` 等待回應。
- `ResponseTracker` 同時處理 ACK 與模組回應：routing 錯誤視為失敗；回應須來自目標節點且事件主題相符。SDK 於解碼結果中附加的 protobuf 物件（`raw`）在保存前移除。
- 請求使用目標節點在 NodeDB 中被聽到的 channel；traceroute 的 hop limit 取閘道節點 LoRa 設定。
- traceroute 的 SNR 由韌體以 dB×4 回報，-128 表示未知；無法辨識的轉發節點（`0xFFFFFFFF`）顯示為 `unknown`。
- 訊息、telemetry 請求與 traceroute 共用同一個速率限制器，同一閘道節點的發送額度合併計算。

### 6-3 稽核紀錄

- 會變更節點狀態或在 mesh 上發送的操作，無論成功、失敗或被拒絕，都寫入 `audit_log`。
- 操作者為通過驗證的 token 名稱，由認證 middleware 寫入 ASGI scope，工具透過 request context 取得。
- 稽核紀錄的參數不包含訊息內容，只記錄長度。

## 7. 設定檔

設定檔路徑預設為 `/config/config.yaml`，容器以唯讀方式掛載。token 等敏感值以環境變數提供。

```yaml
server:
  host: 0.0.0.0
  port: 8080

auth:
  tokens:
    - name: desktop-agent
      value_env: MESH_NODE_MCP_TOKEN_DESKTOP

gateways:
  - id: home-gw
    transport: tcp
    host: 192.168.1.50
    port: 4403
  - id: desk-gw
    transport: serial
    device: /dev/serial/by-id/usb-Silicon_Labs_CP2102_USB_to_UART_Bridge_Controller_0001-if00-port0
    read_only: true

safety:
  read_only: false
  disabled_tools: []
  confirmation_ttl_seconds: 120
  mesh_rate_limit:
    burst: 3
    per_minute: 6

discovery:
  max_scan_prefix: 22
  scan_concurrency: 64
  connect_timeout_seconds: 1.5

storage:
  path: /data/mesh-node-mcp.db
  message_retention_days: 30

logging:
  level: INFO
  format: text
```

## 8. MCP 介面設計原則

- 工具名稱採 `領域_動作` 形式，例如 `gateway_list`、`node_get_info`、`message_send`。
- 工具名稱、描述與參數說明使用英文，描述中註明風險等級與副作用。
- 所有需要指定節點的工具都帶 `gateway` 參數，並保留選填的 `target_node`。
- 回傳採用 `structuredContent`，同時提供簡短文字摘要，供不支援結構化結果的 client 使用。
- 錯誤以明確的錯誤類型回傳，例如 `gateway_not_connected`、`read_only`、`rate_limited`、`confirmation_invalid`、`confirmation_expired`、`confirmation_mismatch`，並附帶建議的下一步。預期錯誤在 services 層以 `ToolFailure` 表示，工具層轉為 MCP 工具錯誤（`isError: true`），文字格式為 `代碼: 訊息 Hint: 建議`。
- 查詢類工具只讀取 SDK 已保存在記憶體中的狀態（NodeDB、連線時取得的設定），不在 mesh 上發送封包。NodeDB 由 SDK 讀取執行緒持續更新，讀取時在 worker 執行緒上複製一份快照。
- channel 資訊只回傳金鑰類型（`none`、`default_key`、`default_key_variant`、`aes128`、`aes256`），不回傳金鑰與 channel URL。

## 9. 容器與部署

| 項目 | 設計 |
|---|---|
| 映像檔 | `ghcr.io/<owner>/mesh-node-mcp`，標籤依 SemVer（`1.2.3`、`1.2`、`1`、`latest`） |
| 執行帳號 | 非 root 帳號，加入 `dialout` 群組；host 裝置群組 ID 不同時，以 compose `group_add` 調整 |
| Volume | `/config`（唯讀，設定檔）、`/data`（資料庫） |
| Port | 8080（可調整） |
| healthcheck | 服務定期寫入容器內狀態檔，`HEALTHCHECK` 執行 `mesh-node-mcp healthcheck` 讀取。只反映服務本身是否正常；閘道節點離線不會使容器變成 unhealthy，以免節點離線時容器被反覆重啟 |
| compose 範本 | `compose.yaml`（TCP 或指定序列埠裝置）；`compose.serial-detect.yaml`（掛載 `/dev` 並設定 `device_cgroup_rules`，僅 Linux） |
| 授權檔案 | 映像檔內 `/licenses` 放置 GPL-3.0 全文與第三方授權清單；OCI label `org.opencontainers.image.licenses="MIT AND GPL-3.0-only"` |

## 10. 專案結構

```
.
├── src/mesh_node_mcp/
│   ├── __main__.py              # 進入點：serve、check-config、healthcheck
│   ├── app.py                   # 組裝設定、儲存、閘道管理與 MCP server
│   ├── config.py                # 設定檔模型
│   ├── errors.py                # 回報給 Agent 的預期錯誤（錯誤代碼與建議）
│   ├── auth.py                  # Bearer token middleware
│   ├── health.py                # 心跳檔寫入與健康檢查
│   ├── logging_setup.py         # 日誌格式設定
│   ├── gateway/
│   │   ├── connection.py        # 建立 SDK interface、讀取節點身分
│   │   ├── manager.py           # 閘道節點註冊、生命週期、重連
│   │   ├── models.py            # 連線狀態與節點身分資料模型
│   │   ├── worker.py            # 專屬執行緒與工作佇列
│   │   ├── events.py            # pubsub 事件橋接
│   │   └── firmware.py          # 韌體版本判斷
│   ├── discovery/
│   │   ├── serial_ports.py
│   │   ├── network_scan.py
│   │   └── usb_ids.py
│   ├── services/
│   │   ├── audit.py             # 稽核紀錄
│   │   ├── diagnostics.py       # telemetry 請求與 traceroute
│   │   ├── responses.py         # 依 requestId 對應 ACK 與回應
│   │   ├── operations.py        # 變更流程（唯讀、差異、確認、稽核）
│   │   ├── access.py            # 在閘道節點 worker 上執行並轉換錯誤
│   │   ├── registry.py          # 服務集合，供 MCP 工具註冊使用
│   │   ├── protobuf.py          # protobuf 轉換輔助
│   │   ├── gateways.py
│   │   ├── nodes.py
│   │   ├── messages.py
│   │   ├── node_config.py
│   │   ├── channels.py
│   │   └── device_actions.py
│   ├── safety/
│   │   ├── risk.py              # 風險等級與 tool annotations
│   │   ├── confirmation.py      # 兩段式確認碼
│   │   ├── diff.py              # 目前值與新值差異
│   │   ├── policy.py            # 唯讀檢查
│   │   ├── rate_limit.py        # mesh 發送速率限制
│   │   └── redaction.py         # 敏感欄位遮蔽
│   ├── storage/
│   │   ├── database.py
│   │   ├── migrations.py
│   │   └── repositories.py
│   └── mcp/
│       ├── server.py
│       └── tools/
│           ├── common.py
│           ├── gateways.py
│           ├── diagnostics.py
│           ├── discovery.py
│           ├── nodes.py
│           ├── messages.py
│           ├── config.py
│           ├── channels.py
│           └── device.py
├── tests/
│   ├── unit/
│   ├── integration/
│   └── fakes/
├── config/config.example.yaml
├── compose/
│   ├── compose.yaml
│   └── compose.serial-detect.yaml
├── docs/
├── scripts/gen_third_party_licenses.py
├── .github/workflows/
├── Dockerfile
├── LICENSE
├── THIRD_PARTY_LICENSES
├── README.md
├── README.zh-TW.md
├── pyproject.toml
└── uv.lock
```

相依方向：`mcp` → `services` → `gateway`、`storage`、`safety`。`services` 不依賴 `mcp`，`gateway` 不依賴 `services`。

## 11. 測試策略

| 層級 | 做法 |
|---|---|
| 單元測試 | `tests/fakes` 提供假的 interface 與 pubsub 事件，測試 services、safety、discovery 與 worker 的排程行為 |
| MCP 測試 | 以 `mcp` SDK 的 in-memory client 呼叫工具，驗證參數驗證、錯誤類型與結構化回傳 |
| 整合測試 | 以 meshtasticd 模擬節點透過 TCP 連線，驗證實際 SDK 行為 |
| 實機測試 | 發版前以實體節點（Serial 與 TCP 各一）執行檢查清單 |

## 12. 待查證事項

| 項目 | 影響範圍 |
|---|---|
| `meshtastic` SDK 2.7.11 與韌體 2.7.15 以上版本的相容性（以實機驗證） | 依賴版本鎖定 |
| SDK 同一行程內建立多個 interface 時，除 `publishingThread` 外是否還有其他模組層級共用狀態造成干擾 | 4-3、4-4 |
| 韌體 TCP API 是否允許多個 client 同時連線（例如手機 App 與本服務並存） | 部署文件 |
| 容器內無 udev 時，`pyserial` 能否取得 USB VID/PID | DSC-1 |
| macOS Docker Desktop 容器連線區網節點被拒絕（host 可連線、容器可連路由器），疑似 macOS「區域網路」隱私權限 | 部署文件 |
| meshtasticd 模擬器映像檔能否用於 CI | 整合測試 |
