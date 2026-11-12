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
| Serial 偵測 | `pyserial` `serial.tools.list_ports` | 搭配內建 USB VID/PID 對照表；探測時直接開啟序列埠進行握手 |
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
| tasks 改為官方擴充（`io.modelcontextprotocol/tasks`） | 不採用：目前連線的 Agent 只讀取工具結果的文字內容，不支援此擴充。C-7 以 job id 加上查詢與取消工具實作（6-2） |
| Streamable HTTP 請求本文上限 4 MiB | 工具參數皆為小型資料，不受影響 |
| server 主動送出的通知需要 client 保持連線，且通知不會讓 Agent 開始新的一輪 | 不以 MCP 通知傳遞新訊息；事件通知採 webhook（6-5），對話模式採等待型工具，client 有 webhook 端點時改由 webhook 觸發（6-6） |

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
- 韌體同一時間只服務一個 TCP client：新的 client 連入時，既有的 TCP 連線會被關閉（ESP32、韌體 2.7.15 實測）。SDK 的 `TCPInterface` 在寫入失敗時會自行重連，且不發出 `meshtastic.connection.lost`，因此被踢掉的一方通常會悄悄搶回連線。手機 App 或其他程式若以 Wi-Fi 連同一顆閘道節點，會與本服務互相中斷；部署指南（`docs/deployment.md`）說明閘道節點的 TCP API 應只給本服務使用。USB/Serial 與藍牙連線不受此限制。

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

- 啟動時載入設定檔中的固定節點與資料庫中的動態節點，分別建立 worker。資料庫中的動態節點若與設定檔的 id 或位址衝突（例如設定檔之後才加入同一個節點），略過並記錄警告。
- 執行期間可新增、移除動態節點（C-3）：新增時立即啟動 supervisor；移除時先取消 supervisor，等它結束後才關閉 interface 並停止 worker。設定檔中沒有任何閘道節點時，GatewayManager 仍持續執行，以接手之後新增的節點。
- 移除時若 worker 正在建立 interface，無法中斷該阻塞呼叫；interface 建立完成後會檢查節點是否已被移除，已移除則立即關閉，避免殘留連線。
- 同一 TCP 位址（主機名稱不分大小寫加 port）或同一序列埠不可被兩個閘道節點使用；設定檔驗證與動態新增皆檢查。
- 斷線時以指數退避重連（2、4、8 秒，上限 60 秒，加入隨機抖動），並記錄連線狀態：`connecting`、`connected`、`disconnected`、`stopped`。是否重連依該閘道節點的重連策略（4-6）。
- 收到 `connection.lost` 時捨棄舊 interface 並建立新的 interface。關閉 interface 前先自 EventBridge 取消註冊，使 `close()` 發出的事件被忽略。
- interface 建立後立即註冊至 EventBridge 並確認仍為連線狀態，避免遺漏設定期間發生的斷線。
- 唯讀與連線狀態分開表示。`read_only_reasons` 可能包含：`global`（全域設定）、`gateway_config`（閘道節點設定）、`firmware_unsupported`（低於 2.7.15，C-8）、`firmware_unknown`（無法判定版本）。
- 連線完成後讀取節點編號（node num）：若與其他已連線閘道節點重複（例如同一顆節點同時以 Serial 與 TCP 加入），拒絕後加入者。
- 同一序列埠路徑不可被兩個閘道節點使用；探索工具（DSC-2）也不可對使用中的序列埠握手。

### 4-6 重連策略與手動停止（C-9～C-11）

節點的 TCP API 同時只服務一個 client（4-2），因此需要一種方式讓服務放開某個節點的連線，而不必停掉整個服務。設計比照 Docker：策略宣告於設定檔，期望狀態由工具變更。

| 策略 | 服務啟動時 | 非預期斷線後 | 手動停止後 |
|---|---|---|---|
| `unless-stopped`（預設） | 連線 | 指數退避重連 | 維持停止，服務重啟後仍停止 |
| `no` | 連線一次 | 維持停止 | 維持停止 |

- 不提供 `always` 與 `on-failure`。`always` 與 `unless-stopped` 的差別只在於啟動時覆蓋手動停止，對持有節點唯一 TCP 連線的服務而言過於危險；mesh 節點本來就經常斷線，以失敗次數決定是否重連會誤判。
- 策略為宣告式，工具只變更期望狀態（`gateway_stop`、`gateway_start`）。兩者不接觸節點，但會使服務停止接收，因此列為 `write` 風險並寫入稽核紀錄。因為不變更任何設定，設定檔宣告的閘道節點也適用（`gateway_remove` 則不適用，見 C-2）。
- 手動停止保存於 `gateway_stops` 資料表。設定檔的閘道節點在 `gateways` 表沒有資料列，因此狀態另立一表，以閘道節點 id 為主鍵。策略 `no` 造成的停止不寫入資料表，因為下次服務啟動應當再連線一次。
- 停止時 supervisor 不結束，只停在等待啟動的狀態；退避等待期間收到停止要求會立即生效。連線狀態沿用 `stopped`，另以 `stopped_reason` 區分 `manual` 與 `policy`，使 Agent 能分辨「服務被要求停止」與「斷線後策略不重連」。
- `gateway_list` 回報 `stopped_since`，讓訊息與樣本資料的空白期間可與節點安靜區分。
- 工具呼叫落在停止中的閘道節點時，`gateway_not_connected` 的建議改為呼叫 `gateway_start`；否則 Agent 會依「服務會自動重連」的提示無限等待。

### 4-7 節點探索

探索只回報結果，不自動加入閘道節點（DSC-5）；結果附上可直接用於 `gateway_add` 的參數。已被閘道節點使用的序列埠或 TCP 位址一律不連線，TCP 閘道節點的主機名稱先解析成 IPv4 位址再比對。

身分握手（`discovery/handshake.py`）：

- 完整建立 SDK interface 會下載整個 NodeDB（實測 200 個節點的 NodeDB 需數秒以上），探索只需要節點身分，因此直接實作 stream API 的最小握手：訊框為 `0x94 0xC3`、兩位元組長度與 protobuf。
- 以 `want_config_id` 69420 要求設定，韌體收到此值時不傳送其他節點的 NodeDB 項目。取得 `my_info`、節點自身的 `node_info` 與 `metadata` 後即送出 `disconnect` 並關閉連線，不等待其餘設定。實測 TCP 約 0.3 秒可識別節點。
- 序列埠連線上夾雜節點的除錯日誌文字，解碼器略過訊框以外的位元組。

網段掃描（`discovery/network_scan.py`，DSC-3、DSC-4）：

- 僅接受 IPv4 私有網段（10/8、172.16/12、192.168/16），範圍不得大於 `discovery.max_scan_prefix`（預設 /22），並行數與連線逾時依 `discovery` 設定。
- 每個位址只建立一條連線，連線成功就在同一條連線上握手，避免 4-2 所述「剛關閉又立即連線會被重置」的問題。
- 依 4-2 的單一 TCP client 限制，識別節點時會中斷該節點現有的 TCP client，因此掃描列為 `write` 風險並寫入稽核紀錄。實測一個 /24（254 個位址）約 6 秒完成。
- 連接埠有回應但未完成握手的位址列於 `other_open_addresses`。

序列埠（`discovery/serial_ports.py`，DSC-1、DSC-2）：

- 列出序列埠只讀取作業系統提供的資訊，不開啟序列埠；依 USB VID/PID 標示常見於 Meshtastic 板子的介面（`discovery/usb_ids.py`），並對應 `/dev/serial/by-id` 穩定路徑。USB-UART 晶片是通用零件，標示只代表值得探測。
- 探測時放開 DTR、RTS 並清除 HUPCL 後才開啟，以降低 ESP32 板子被重置的機率；部分 USB 橋接晶片仍可能觸發重置，因此只探測 Agent 明確指定的序列埠，列為 `write` 風險並寫入稽核紀錄。

### 4-8 多閘道節點的資源考量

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

工具宣告的是它可能達到的最高風險。部分工具只有特定欄位屬於高風險（例如 `config_set` 改 hop limit 與改 region），由服務在規劃變更時依實際會變動的欄位決定這次呼叫的風險，只有實際風險為 `dangerous` 時才要求確認碼；實際風險不可高於宣告風險。回傳結果的 `risk` 欄位標示這次呼叫的實際風險。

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

- 綁定 token 名稱、操作名稱、閘道節點、參數與預覽的變更內容的雜湊（參數順序不影響雜湊）。節點目前值若在預覽與確認之間被改變，變更內容不同，確認碼即不符，需重新預覽。
- 時效預設 120 秒（`safety.confirmation_ttl_seconds`），只能使用一次；驗證不符時該確認碼同時作廢。
- 存於記憶體，服務重新啟動後失效。
- 依 MCP 無狀態設計，確認碼以一般工具參數傳遞；預覽以正常結果回傳（非錯誤），`next_step` 指示 Agent 先向使用者展示並取得同意。

稽核紀錄的參數含有秘密時（Wi-Fi 密碼、channel 金鑰、channel URL），服務另外提供遮蔽後的稽核參數；確認碼仍綁定原始參數。管理服務本身而非節點的操作（新增、移除閘道節點）不檢查閘道節點唯讀。

### 5-4 高風險欄位與動作

| 範圍 | 需確認的變更 |
|---|---|
| LoRa | `region`、`use_preset`、`modem_preset`、`bandwidth`、`spread_factor`、`coding_rate`、`frequency_offset`、`channel_num`、`override_frequency`、`tx_enabled` |
| 管理權限 | `security.admin_key`、`security.admin_channel_enabled`、`security.is_managed` |
| TCP 閘道節點的連線 | `network.wifi_enabled`、`wifi_ssid`、`wifi_psk`、`eth_enabled`、`address_mode`、`ipv4_config`、`power.is_power_saving` |
| Serial 閘道節點的連線 | `security.serial_enabled` |
| Channel | 既有 channel 的名稱或金鑰變更（節點以名稱與金鑰的雜湊辨識 channel）、刪除 channel、以 replace 模式匯入 channel URL 或匯入時變更 radio 設定 |
| NodeDB | `node_add` 取代閘道節點已保存的不同公鑰 |
| 裝置動作 | reboot、shutdown、factory reset、NodeDB reset，一律需確認 |
| 遠端節點 | 見 5-11：LoRa、睡眠與省電、管理權限、primary channel、重新開機與金鑰，另有一律拒絕的寫入 |

連線類欄位設錯時節點會脫離本服務，通常需要現場處理，因此依閘道節點的連線方式列為高風險。

### 5-5 其他元件

| 元件 | 職責 |
|---|---|
| `safety/policy.py` | 唯讀檢查與原因說明 |
| `safety/rate_limit.py` | 以閘道節點為單位的 token bucket，限制會送上 mesh 的操作；參數格式錯誤等在發送前即被拒絕的請求不消耗額度 |
| `safety/redaction.py` | 回傳前遮蔽私鑰、Wi-Fi 密碼、MQTT 密碼、藍牙配對 PIN |

### 5-6 寫入閘道節點

- 寫入以 AdminMessage 透過 USB/TCP 連線送往閘道節點自身，不經 LoRa 發送，因此不受 mesh 速率限制。不使用 SDK `Node` 的寫入方法，因為它們會印到標準輸出、參數錯誤時結束行程，且不回傳比對回覆所需的封包 id。
- 送出時要求回應，韌體以 routing 封包回覆：`NONE` 表示已接受，其他原因（例如 `NOT_AUTHORIZED`、`BAD_REQUEST`）轉為 `node_rejected` 錯誤。
- 實測閘道節點處於 Wi-Fi 省電時，剛喚醒後送出的第一個 admin 請求可能遺失，因此逾時未收到回覆時重送一次；使用的指令皆為設定狀態，重送無副作用。仍未收到回覆時結果標示未確認（`admin_messages_acknowledged`），不視為失敗，因為套用變更而重新開機的節點可能來不及回覆。
- 一次需要多個指令時（例如刪除 channel 後重寫後續 channel、以 replace 模式匯入 URL），以 `begin_edit_settings`／`commit_edit_settings` 包成交易，節點只儲存與重新開機一次。
- 節點接受後，同步更新 SDK 保存在記憶體中的設定、channel 與 NodeDB，使查詢工具立即反映變更；節點若已重新開機斷線則略過，重新連線時會重新讀取。
- config 區段寫入時送出整個區段：以目前值為底合併指定欄位，未指定的欄位維持原值。
- 設定 owner 時一併送出目前的 `is_licensed`，因為韌體每次都會以訊息中的值覆寫。owner 有變更時節點會重新開機（`AdminModule::handleSetOwner`），結果附上提醒。
- 校時（F-43，`node_set_time`）送出 `set_time_only`，值為服務時鐘的 Unix 秒數，風險為 `write`。韌體以 NTP 品質套用（`perhapsSetRTC`，2.7.26）：目前時鐘品質低於 NTP（未校時、裝置 RTC、從其他節點得知）時採用；已是 NTP 或 GPS 品質時，距上次校時超過 30 分鐘才採用；早於韌體建置時間的值一律忽略。忽略時沒有任何回覆，節點仍回 `NONE`，因此結果只表示節點已接受指令，並在說明中列出上述規則。
- 連線狀態（F-44，`node_connection_status`）以 `get_device_connection_status_request` 查詢，風險為 `read`。回覆只包含節點硬體具備的介面（Wi-Fi、乙太網路、藍牙、序列埠）；藍牙配對 PIN 遮蔽後回傳。

### 5-7 金鑰對（F-36）

`config_set` 不接受 `security.private_key`、`security.public_key`，金鑰只能透過 `security_regenerate_keys`、`security_set_keys` 變更，兩者皆為 `dangerous`。專用工具負責檢查金鑰、不在結果中回傳私鑰，並在預覽中說明對其他節點的影響（加密 DM 要等對方收到新的 node info 才恢復；把舊公鑰列為 admin key 的節點不再接受此節點的遠端管理）。

- 韌體行為（`AdminModule::handleSetConfig`，2.7.15）：收到 security 區段時，私鑰為 32 位元組則以 Curve25519 由私鑰重算公鑰並覆寫送來的公鑰；私鑰為空則產生新的金鑰對。licensed（ham）模式或 region 未設定時兩者都不執行，金鑰照送來的值保存。
- 重新產生：送出私鑰與公鑰皆為空的 security 區段。licensed 模式或 region 未設定時拒絕，避免把金鑰清空。
- 設定金鑰：只需私鑰，以 X25519 推算公鑰（已以 RFC 7748 測試向量及實機驗證與韌體一致）；另給公鑰時僅作比對，不一致即拒絕。私鑰與推算出的公鑰一起送出，licensed 模式下也能正確保存。稽核紀錄遮蔽私鑰。
- security 變更不會使節點重新開機，SDK 保存的設定不會自動更新，因此寫入後以 `get_config_request` 向節點查詢 security 區段（`AdminSender.query`），更新 SDK 的副本並回傳節點實際的公鑰。查詢未獲回應時結果註明，不視為失敗。

### 5-8 設定備份與還原（S-4）

備份範圍比照官方 CLI 的設定匯出（`DeviceProfile`：長名與短名、channel、config、module config、固定座標、鈴聲、罐頭訊息），另外保存 `is_unmessagable`、`is_licensed` 與全部 8 個 channel 位置的原樣。

- 擷取：以 admin get 請求（`get_owner_request`、`get_config_request`、`get_module_config_request`、`get_channel_request`、罐頭訊息與鈴聲）直接向節點讀取，不使用 SDK 的副本，因為其他 client 在服務連線後所做的變更不會反映在副本中。韌體沒有讀取固定座標的請求，固定座標與 CLI 一樣取自節點自身的 NodeDB 項目。實測韌體 2.7.26 讀取 27 個項目約 1.5 秒。
- 韌體的 get 回應包含 Wi-Fi 密碼、私鑰等秘密，因此快照是完整的。較舊韌體不認得的 module 回傳空的區段，罐頭訊息與鈴聲由選用模組回應，未編入時完全不回應（只等一次、4 秒），這些都列在 `missing`。
- 快照以 protobuf 編碼存在 `config_backups` 資料表，屬於節點（node num）而非閘道節點 id。結果只列出存了哪些秘密欄位，不回傳內容；建立與刪除都寫入稽核紀錄。
- 還原（`config_restore`，`dangerous`）：只接受同一顆節點的備份，避免把另一顆節點的身分與金鑰複製過來。先向節點讀取目前值，與備份逐項比較，只寫入不同的部分；秘密欄位在預覽中遮蔽，channel 金鑰只顯示種類。順序比照 CLI（owner、channel、罐頭訊息、鈴聲、固定座標、config、module config），多個指令包在同一個編輯交易中，節點只存檔、重開機一次。目前韌體沒有的區段不寫入，列在結果的 `not_restored`。
- 確認碼綁定預覽的變更內容，節點在預覽與確認之間被改變時需重新預覽。

### 5-9 遠端管理（F-26～F-29、F-33～F-35、F-39、F-45）

遠端節點以獨立的 `remote_*` 工具管理，不在既有工具加上指定遠端節點的參數。既有工具讀取的是 SDK 保存的閘道節點副本，寫入後同步更新副本、多個指令包成交易，高風險欄位也依閘道節點的連線方式判定，這些前提對遠端節點都不成立；另外分開也讓營運者能以 `disabled_tools` 整組停用遠端管理。

韌體行為（`AdminModule`、`Router`，2.7.15，2.7.26 實機相同）：

- 授權檢查依序為：回覆類訊息直接放行；舊式 `admin` channel（`admin_channel_enabled` 關閉時回 `NOT_AUTHORIZED`）；PKI 加密且送件者公鑰在 `security.admin_key` 的三個位置之一（不符時回 `ADMIN_PUBLIC_KEY_UNAUTHORIZED`）；其餘回 `NOT_AUTHORIZED`。get 請求同樣要通過授權，因此 `get_device_metadata_request` 可用來確認信任狀態。
- 除了 get 請求，遠端的每個指令都要帶 session passkey，否則回 `ADMIN_BAD_SESSION_KEY`。passkey 為 8 位元組，從節點產生時起 300 秒內有效；收到 get 請求時若已產生超過 150 秒則換新，並附在 get 的回覆中。因此回覆中拿到的 passkey，從送出請求起算至少還有 150 秒可用。
- 用戶端要求 PKI 加密而閘道節點的 NodeDB 沒有目標節點的 32 位元組公鑰（或閘道節點為 licensed 模式）時，閘道節點自己回 `PKI_FAILED`。目標節點解不開封包時（`ReliableRouter::sniffReceived`，2.7.15 與 2.7.26 相同），沒有閘道節點的公鑰回 `PKI_UNKNOWN_PUBKEY`，存著不同的公鑰回 `NO_CHANNEL`。韌體只保留第一次學到的公鑰，帶著不同公鑰的 NodeInfo 會被丟棄（`NodeDB::updateUser`），所以舊公鑰會一直留著，直到那筆節點紀錄被移除。閘道節點收到 `PKI_UNKNOWN_PUBKEY` 時會主動把自己的 NodeInfo 送給對方。
- 對 PKI 請求的回覆同樣以 PKI 加密，因此設定區段中的秘密在空中傳輸時受保護。
- 成功執行的指令不會有任何回覆：`AdminModule` 最後產生的無錯誤回覆因請求為 PKI 而被標成 PKI，但 `Router::perhapsEncode` 不以 PKI 加密 routing 封包，遇到要求 PKI 的 routing 封包回 `PKI_FAILED` 並丟棄；傳送層 ACK 則因已有模組回覆而略過（`AdminModule` 的註冊順序在 `RoutingModule` 之前）。授權與 passkey 檢查的錯誤在提早返回的分支送出，未標 PKI，會正常送回；`BAD_REQUEST` 這類在指令處理中產生的錯誤則同樣被丟棄。目標節點不回 ACK，閘道節點若沒聽到鄰居轉發，會重傳到放棄並回報 `MAX_RETRANSMIT`，但指令可能已執行。
- 通過 PKI 授權後，目標節點會把管理端節點設為最愛（角色為 `CLIENT_BASE` 時除外）。
- `set_favorite_node`、`remove_favorite_node` 只在目標節點的 NodeDB 有該節點時才變更，沒有時不做任何事；變更立即存檔，不重新開機。
- `begin_edit_settings` 沒有逾時，commit 遺失時節點會一直延後存檔與重新開機，因此遠端不使用編輯交易。

官方 SDK 與 CLI（2.7.11）的做法：`--dest` 取得的 `Node` 與本機共用相同方法，`_sendAdmin` 對目標送出 `pkiEncrypted=True` 的封包並附上快取的 passkey；寫入前以 `ensureSessionKey()` 送 `SESSIONKEY_CONFIG` 的 get 請求取得 passkey。SDK 的 passkey 快取不會過期，CLI 等待回覆最多 300 秒且不重送，並拒絕對遠端節點整份匯入或匯出設定。

服務的做法（`services/remote_admin.py`、`services/remote.py`）：

- 封包以 `pki_encrypted`、channel 0 送往目標節點，要求 ACK 與回應，只送一次（韌體負責重傳；寫入前的讀取例外，見下）；get 請求等待 `remote_admin.reply_timeout_seconds`（預設 90 秒），指令只等可能的拒絕，等待 `remote_admin.command_wait_seconds`（預設 30 秒）。
- 送出前在閘道節點上檢查：目標不是閘道節點本身、閘道節點有私鑰且不是 licensed 模式、NodeDB 有目標節點的公鑰。缺少公鑰時不發送，直接回報 `remote_key_unknown`。
- 回覆依來源判斷：目標節點的 routing 錯誤為節點拒絕，`ADMIN_PUBLIC_KEY_UNAUTHORIZED`、`NOT_AUTHORIZED` 轉為 `remote_not_trusted`，`PKI_UNKNOWN_PUBKEY` 轉為 `remote_key_unknown`，`NO_CHANNEL` 轉為 `remote_key_mismatch`；其他節點（通常是閘道節點自己）的 routing 錯誤表示送不到或無法加密，`PKI_FAILED` 轉為 `remote_key_unknown`，其餘轉為 `remote_unreachable`；閘道節點自己回的無錯誤 routing 只是 implicit ACK，不代表目標收到。
- passkey 由服務自行快取並記錄請求送出時間，120 秒內重複使用，超過就以 `get_device_metadata_request` 重新取得，同時更新韌體版本（F-29）。寫入收到 `ADMIN_BAD_SESSION_KEY` 時重新取得一次再送。
- 寫入前的讀取（取得 passkey 的請求，以及遠端設定寫入前讀取目前值的 get 請求，5-11）沒有回覆或閘道節點送不到（`MAX_RETRANSMIT` 等）時重送一次，第二次也遇到速率限制時改為等待；目標節點的拒絕、`PKI_FAILED` 不重送。多跳時單一封包遺失很常見，官方 app 的使用者也是再按一次。純讀取的工具（`remote_config_get`、`remote_node_get_owner`、`remote_channel_list`、`remote_node_probe`）與寫入後的讀回不重送：前者由呼叫端決定是否再試，讀回不影響寫入本身，背景讀回另有 3 次嘗試。
- 寫入前要求目標韌體版本已知且不低於 2.7.15；版本取自最近一次裝置資訊，passkey 仍有效但沒有版本時也會重新查詢。
- 每個送出的封包各自取得一次 mesh 速率限制額度；閘道節點唯讀時拒絕。查詢工具不寫入節點，但會在 mesh 上發送，因此風險等級為 `write`，並寫入稽核紀錄。
- 指令等待時間內沒有拒絕，即視為已送出，影子清單記為「未確認」；指令收到閘道節點的 `MAX_RETRANSMIT` 時同樣記為「未確認」並提醒，不當成送不到，且這兩種情況都不記為最後錯誤。`PKI_FAILED` 等閘道節點未送出的錯誤仍是失敗。
- 逾時的請求交給背景工作繼續等，送出後 5 分鐘內到達的回覆仍更新可管理節點清單；最愛變更收到目標節點的拒絕時回復為變更前的項目，收到接受（會回覆的韌體）時改為「已接受」，閘道節點的 `MAX_RETRANSMIT` 不改變項目。
- 可管理節點清單（`remote_nodes`）以閘道節點的 node num 與公鑰為鍵：信任是對閘道節點的金鑰對而言，閘道節點換金鑰後舊的信任狀態不再適用，清單只列出目前金鑰的項目，並回報其他金鑰留下的筆數。信任狀態：收到授權通過的回覆（包括 `ADMIN_BAD_SESSION_KEY`，passkey 檢查在授權之後）為 `trusted`；被拒絕授權為 `not_trusted`；尚未有結論為 `unknown`。送不到與逾時不改變信任狀態，只記錄為最後錯誤。
- 遠端 NodeDB 的刪除與新增（`remote_node_remove`、`remote_node_add`）與最愛變更共用同一套送出流程（passkey、`ADMIN_BAD_SESSION_KEY` 重試一次、拒絕判斷、晚到回覆）。韌體規則同 5-10。因為無法讀取遠端 NodeDB，兩者都不預覽目前值、一律送出。刪除時拒絕目標節點自己與管理端閘道節點；新增時未指定的欄位取自管理端閘道節點自己 NodeDB 中該節點的紀錄。影子清單的處理：刪除原本記為最愛的節點時記為已移除；新增時依韌體規則記為最愛（`ignored` 或目標角色為 `CLIENT_BASE` 時不記）。
- 遠端校時與連線狀態（F-45，`remote_node_set_time`、`remote_node_connection_status`）：校時與最愛變更共用同一套指令流程，韌體規則同 5-6，成功時同樣沒有回覆；連線狀態與 `remote_config_get` 共用 get 請求的流程（等待、晚到回覆、可管理節點清單），兩者風險皆為 `write`。
- 影子清單（`remote_favorites`、`remote_favorite_snapshots`）屬於節點（node num），不屬於閘道節點。查詢時先以每個已連線閘道節點自身的 NodeDB 更新其快照（直連快照取代該節點先前所有項目），再加上之後經由服務的變更。信任狀態第一次變為 `trusted` 且已知目標角色不是 `CLIENT_BASE` 時，記錄一筆「推斷」的項目（管理端閘道節點），並在結果中提醒。

### 5-10 NodeDB 節點的新增與刪除（F-38）

`node_remove`、`node_add` 只作用於閘道節點自己的 NodeDB，與最愛、忽略一樣以 AdminMessage 經 USB/TCP 送出。官方 SDK 對應 `Node.removeNode`、`Node.addContactURL`（CLI 的 `--remove-node`、`--add-contact`）。

韌體行為（`AdminModule`、`NodeDB::removeNodeByNum`、`NodeDB::addFromContact`，2.7.15 與 master 相同）：

- `remove_by_nodenum` 不檢查是否為節點自己，也不檢查節點是否存在（不存在時什麼都不做），刪除後立即存檔，不重新開機。最愛、忽略、公鑰與手動驗證標記都存在該筆紀錄中，會一起消失；節點下次被聽到時重新加入。
- `add_contact` 以聯絡人中的 user 整筆取代已保存的 user，未帶的欄位會被清空。`should_ignore` 時設為忽略、取消最愛並清除公鑰、裝置數據與位置；否則設為最愛以免 NodeDB 滿時被淘汰（閘道節點角色為 `CLIENT_BASE` 時改為把 last heard 設為現在），`manually_verified` 時加上手動驗證標記。已保存的公鑰有手動驗證標記、聯絡人未帶 `manually_verified` 且公鑰不同時，整個指令被忽略。NodeDB 已滿時先淘汰一筆最舊且非最愛、非忽略、非手動驗證的紀錄（優先選沒有公鑰的）。

服務的做法：

- 刪除：以名稱或 id 解析節點，拒絕閘道節點自己。成功後從 SDK 副本的 `nodes` 與 `nodesByNum` 移除，`node_list` 與節點解析立即反映。結果提醒失去的最愛、忽略、手動驗證標記與公鑰；節點在監看名單中時保留監看項目並提醒。風險為 `write`。
- 新增：輸入 `node_id` 加欄位，或聯絡人連結（解碼方式與 CLI 相同，不可再帶其他欄位）。以 `node_id` 輸入時，未指定的欄位以閘道節點目前保存的值補齊，避免韌體整筆取代時清空名稱或公鑰。預覽依韌體規則推算結果（最愛、忽略、公鑰、手動驗證），手動驗證的公鑰會被韌體忽略的情況直接拒絕，不送出。
- 取代閘道節點已保存的不同公鑰需確認（`dangerous`），其餘為 `write`：韌體只保留第一次學到的公鑰，錯的公鑰會一直留到該筆紀錄被刪除，期間對方解不開閘道節點送的加密 DM。
- 成功後依同樣規則更新 SDK 副本，新節點同時加入 `nodes` 與 `nodesByNum`。

### 5-11 遠端設定（F-37）

遠端節點的設定寫入與讀取沿用 5-9 的送出流程（PKI、passkey、韌體 2.7.15 以上才可寫入、拒絕判斷、晚到回覆、速率限制），以獨立的 `remote_*` 工具提供。

韌體行為（`AdminModule`，2.7.26 原始碼）：

- `set_config`、`set_module_config` 以訊息中的整個區段取代節點的設定，沒有逐欄位寫入；官方 CLI 也是先讀取再整段寫回。
- 重新開機：寫入後節點在 5 秒後重新開機（`saveChanges` 的預設），以下情況除外。device 區段的 `role`、`rebroadcast_mode`、`button_gpio`、`buzzer_gpio` 都沒變；power 區段的 `is_power_saving`、`ls_secs`、`min_wake_secs`、`sds_secs`、`wait_bluetooth_secs`、`on_battery_shutdown_after_secs`、`device_battery_ina_address` 都沒變；display 區段的 `screen_on_secs`、`flip_screen`、`oled`、`displaymode` 都沒變；lora 區段的 `use_preset`、`region`、`modem_preset`、`bandwidth`、`spread_factor`、`coding_rate`、`tx_power`、`frequency_offset`、`override_frequency`、`channel_num`、`sx126x_rx_boosted_gain` 都沒變；security 區段的 `serial_enabled`、`debug_log_api_enabled` 都沒變。position、network、bluetooth 區段一律重新開機。module config 除 `statusmessage` 外一律重新開機。`set_owner` 有變更時重新開機；`set_channel`、固定座標、忽略清單、校時不重新開機。
- security 區段：私鑰不是 32 位元組時節點產生新的金鑰對（licensed 模式或 region 未設定時除外）；`admin_key` 整組以訊息中的值取代；開啟 `is_managed` 而沒有任何 admin key 時韌體自動關閉並警告。
- `set_owner` 每次以訊息中的 `is_licensed` 覆寫。licensed 模式關閉加密，節點從此無法接受 PKI 遠端管理。
- `set_ignored_node` 清除該節點的公鑰、位置與 metrics，只在 NodeDB 有該節點時生效。
- mqtt、serial module 的值不合法時韌體回 `BAD_REQUEST`，但遠端指令處理中產生的錯誤不會送回（5-9），只能由讀回發現。
- `get_owner_request`、`get_channel_request`（index 1～8）可遠端讀取，回覆以 PKI 加密，並附新的 passkey。

工具（遠端請求都在 mesh 上發送，因此讀取也是 `write`）：

| 工具 | 風險 | 指令 | 讀回 |
|---|---|---|---|
| `remote_config_set` | `dangerous`（依欄位，見下） | `set_config`、`set_module_config`，一次一個區段 | 讀回該區段 |
| `remote_node_get_owner` | `write` | `get_owner_request` | — |
| `remote_node_set_owner` | `write` | `set_owner` | `get_owner_request` |
| `remote_position_set_fixed`、`remote_position_clear_fixed` | `write` | `set_fixed_position`、`remove_fixed_position` | position 區段的 `fixed_position` |
| `remote_node_set_ignored` | `write` | `set_ignored_node`、`remove_ignored_node` | 無法讀回（同最愛） |
| `remote_channel_list` | `write` | `get_channel_request` | — |
| `remote_channel_add`、`remote_channel_set` | `dangerous`（依欄位） | `set_channel` | 讀回該 channel |
| `remote_channel_delete` | `dangerous` | `set_channel`：後面的 channel 依序前移一格，最後一格設為 `DISABLED` | 讀回寫入的每個 channel |
| `remote_security_regenerate_keys` | `dangerous` | `set_config`（security，私鑰為空） | 見下 |
| `remote_device_reboot` | `dangerous` | `reboot_seconds` | 回來後的裝置資訊 |

共同流程：

- 讀取、合併、寫入：寫入前以 get 請求讀取目前值（`remote_config_get` 的流程，但服務內部保留未遮蔽的值），以此為底合併指定的欄位並計算差異，沒有變更時回 `no_change`、不發送。get 的回覆附有新的 passkey，所以讀取同時取得寫入所需的 passkey。預覽中的秘密欄位遮蔽。需確認的變更在帶確認碼的第二次呼叫時重新讀取，節點的值在兩次呼叫之間改變時確認碼不符，與本機相同。
- security 區段寫入一律帶回讀到的私鑰，否則節點會產生新的金鑰對；私鑰只存在服務的記憶體中，不進結果、預覽、稽核與資料庫。
- 每個指令單獨送出，不使用編輯交易（5-9）。
- channel 清單維持連續，與官方 Android app、CLI 相同：兩者讀 channel 時都讀到第一個 `DISABLED` 就停，中間留下空位會讓它們看不到後面的 channel。`remote_channel_delete` 因此把後面的 channel 依序前移一格（index k+1 寫到 k，依此類推），再把最後一格設為 `DISABLED`；預覽列出每個會改寫的位置。寫入由低 index 往高 index 依序送出，中途失敗時停止，結果列出已寫入與未寫入的位置，並提示以 `remote_channel_list` 確認；此時清單可能暫時有兩格相同的 channel，重新執行刪除或手動修正即可，不會遺失尚未前移的 channel。
- channel 一次只能讀一個（`get_channel_request` 帶 index + 1）。`remote_channel_list` 從 index 0 依序讀到第一個 `DISABLED` 為止（含該格；8 格都在使用時讀滿 8 個），可用 `index` 只讀一個；第一個之後的讀取失敗時回傳已讀到的部分，其餘列在 `unread`。與 Android app 相同，已有空位的節點（例如舊版工具刪除留下的）看不到空位後面的 channel，結果不另行偵測。
- 服務在記憶體中保留每個遠端節點最近一次讀到的 channel 清單與讀取時間（`remote_channel_list` 完整讀完，或 add、set、delete 寫入並讀回後更新），10 分鐘內有效，服務重新啟動即清除。`remote_channel_add` 必須指定 `psk`（結果不顯示金鑰，隨機金鑰在遠端節點上等於沒有其他節點知道），找空位與檢查名稱重複的方式：
  - 有效的清單：以清單中第一個 `DISABLED` 為目標位置、以清單檢查名稱重複，寫入前只重讀目標位置。該位置已不是 `DISABLED`（有其他管理者改過）時捨棄清單，改為完整讀取。
  - 沒有或已過期：依 `remote_channel_list` 的規則讀到第一個 `DISABLED` 為止。
  - 共同管理的節點在 10 分鐘內被他人改過時，名稱重複檢查可能依據舊資料；目標位置一定重讀，因此不會覆寫他人的 channel。
- `remote_channel_delete` 讀取被刪位置到第一個 `DISABLED` 之間的每一格（不使用保留的清單，因為前移會改寫這些位置），刪除最後一個使用中的 channel 時只需讀一格。
- 一次呼叫中要送多個請求（channel 讀取、讀回）時，遇到速率限制改為等待，不回 `rate_limited`；背景讀回也一樣。
- 讀回確認：依上述韌體規則預估這次寫入是否使節點重新開機，結果以 `expect_restart` 標示。不重新開機的寫入在指令等待（`command_wait_seconds`）後立即以 get 請求讀回並逐欄比對，結果的 `verified` 為是否一致（讀不到時為 null）並列出不一致的欄位。會重新開機的寫入不在呼叫中等待，結果附上 `readback_job_id`：背景工作在送出後 60 秒開始讀回，最多 3 次、間隔 30 秒，結果寫入 `probes`，以 `probe_status` 查詢。
- 讀回工作存於 `probe_jobs`（`operation` 為 `remote_readback`），新增欄位保存要讀的區段與預期值（資料庫 V12）；秘密欄位只保存 SHA-256 雜湊供比對，不保存原值。`probe_start` 不接受這種工作，`probe_cancel` 可以取消。讀回工作不佔用閘道節點「同時一個批次工作」的名額。節點收到答覆或錯誤是拒絕（`remote_not_trusted`、`node_rejected`）時停止，否則讀滿 3 次。服務重新啟動時與其他工作一樣標為 `interrupted`。
- 預估會重新開機的寫入送出後，服務丟棄該節點的 session passkey，下一個指令重新取得。
- 只比對這次變更的欄位（channel 則是整個 channel，因為 `set_channel` 以整個 channel 取代）；沒變更的欄位節點自行調整不算不一致。
- 單次呼叫最長約為讀取與 passkey 請求（各最多兩次 `reply_timeout_seconds`）、指令等待、讀回（`reply_timeout_seconds`）之和，預設約 390 秒；回覆都正常時約為讀取、指令等待、讀回之和。部署文件提醒 MCP client 的工具逾時。

防護（遠端設錯通常要到現場修復）：

- 一律拒絕：
  - 改變 owner 的 `is_licensed`：`remote_node_set_owner` 一律送出讀到的值。
  - 經 `remote_config_set` 改私鑰或公鑰；金鑰只能透過 `remote_security_regenerate_keys` 變更。
  - 寫入後的 `admin_key` 不含管理端閘道節點的公鑰：節點從此不接受這個閘道節點的管理。
  - 把管理端閘道節點或目標節點自己加入忽略清單：忽略會清除公鑰，前者同樣使管理中斷。
  - 刪除或停用 primary channel（index 0）。
- 預設拒絕、明確要求才允許：LoRa 的 `region`、`use_preset`、`modem_preset`、`bandwidth`、`spread_factor`、`coding_rate`、`frequency_offset`、`override_frequency`、`channel_num` 寫入後與管理端閘道節點自己的設定不同時，節點會離開閘道節點所在的無線電頻道，之後閘道節點無法再管理它。呼叫端需帶 `leave_gateway_radio: true`，且仍需確認碼；用於整個 mesh 換頻道時由遠而近逐一切換。
- 需確認（`dangerous`）：上列 LoRa 欄位（與閘道節點相同時）、`tx_enabled`、`tx_power`；device 的 `role`；power 的睡眠與省電欄位（`is_power_saving`、`ls_secs`、`sds_secs`、`min_wake_secs`、`on_battery_shutdown_after_secs`），因為睡眠中的節點收不到管理指令；security 的 `admin_key`（其他位置）、`is_managed`、`admin_channel_enabled`、`serial_enabled`；primary channel 的名稱或金鑰變更（閘道節點從此聽不到該節點的廣播與未加密的拒絕回覆）；既有 secondary channel 的名稱或金鑰變更與刪除；重新開機與重新產生金鑰。
- 其餘欄位為 `write`。網路相關欄位（Wi-Fi、乙太網路）只影響遠端節點自己的連線（例如它的 MQTT 上傳），不影響閘道節點與它的 LoRa 連線，因此不列為高風險，但預覽註明節點會重新開機。

重新產生金鑰（`remote_security_regenerate_keys`）：

- 送出私鑰與公鑰皆為空、其餘值為讀到的 security 區段。節點產生新的金鑰對後，閘道節點保存的是舊公鑰，而韌體不會以新公鑰取代（`NodeDB::updateUser`），因此在閘道節點學到新公鑰之前，遠端管理與加密 DM 都會失敗。
- 指令送出後，服務在閘道節點的 NodeDB 刪除該節點（同 `node_remove`），再以 `nodeinfo_request` 向它要新的使用者資訊；收到時結果回報新公鑰，沒收到時說明節點下次廣播 NodeInfo 後會自動恢復。為此 `nodeinfo_request` 接受 NodeDB 中沒有的 `!id`，以 channel 0 送出。
- 預覽說明：其他保存舊公鑰的節點在刪除該筆紀錄前，與它之間的加密 DM 都會失敗；把它的舊公鑰列為 admin key 的節點不再接受它的管理。
- 不提供以私鑰設定遠端節點金鑰（本機 `security_set_keys` 的遠端版本），因為需要把另一顆節點的私鑰經 mesh 送出。

重新開機（`remote_device_reboot`）：送出 `reboot_seconds` 後回傳讀回工作，在預定重新開機時間加 60 秒後以 `get_device_metadata_request` 確認節點回來，結果寫入 `probes`。

## 6. 資料儲存

SQLite 資料庫位於 `/data/mesh-node-mcp.db`（WAL 模式）。服務共用單一連線，以鎖序列化存取，並在 worker 執行緒中執行，避免阻塞事件迴圈。啟動時依序套用尚未執行的遷移；若資料庫版本比目前程式新，拒絕啟動，不做修改。

| 資料表 | 內容 |
|---|---|
| `schema_version` | 遷移版本 |
| `messages` | 收到與送出的文字訊息，依保留天數定期清除（每 6 小時） |
| `audit_log` | 稽核紀錄 |
| `gateways` | 透過 MCP 動態新增的閘道節點（C-3），欄位與設定檔的閘道節點項目相同 |
| `gateway_stops` | 手動停止的閘道節點（C-10），有資料列即表示停止 |
| `config_backups` | 節點設定快照（S-4），含私鑰、Wi-Fi 密碼、channel 與 MQTT 金鑰 |
| `watch_list` | 各閘道節點的監看名單（W-1），含節點最後已知的名稱（W-7） |
| `node_samples` | 監看節點的封包樣本（W-2），依保留天數定期清除 |
| `arrival_buckets` | 每個閘道節點、每個節點、每 10 分鐘一格的收包次數，分無線電與 MQTT 兩種路徑；依 `storage.arrival_retention_days` 定期清除 |
| `probe_jobs` | 批次探測工作（C-7）與遠端寫入後的讀回工作（F-37）：目標節點、狀態、起訖時間，讀回工作另存要讀的項目與預期值（秘密欄位只存 SHA-256 雜湊） |
| `probes` | 每次 traceroute、telemetry 等主動請求與遠端讀回的結果，含沒有回應的嘗試；與已結束的工作一起依 `storage.probe_retention_days` 定期清除 |
| `webhook_endpoints` | 各 token 的 webhook 端點（E-1），含簽章金鑰、選填的 Authorization 值與最近一次派送結果 |
| `webhook_subscriptions` | webhook 訂閱（E-4） |
| `webhook_failures` | webhook 派送失敗紀錄（E-9），依保留天數定期清除 |
| `remote_nodes` | 可遠端管理的節點（F-28）：信任狀態、韌體版本、角色、最後探測、最後成功與最後錯誤，以閘道節點的 node num 與公鑰為鍵 |
| `remote_favorites` | 遠端節點最愛清單影子資料（F-35），每一項含來源與狀態 |
| `remote_favorite_snapshots` | 各節點最後一次直連快照的時間 |

### 6-1 訊息

- 所有閘道節點收到的 `meshtastic.receive.text` 事件由 `MessageRecorder` 經記憶體佇列寫入資料庫，事件回呼不直接存取資料庫。
- 節點在 client 重新連線時會重送暫存的訊息；以（閘道節點、發送節點、封包 id）的唯一索引去除重複。
- 收到訊息的時間採用服務收到事件的時間，不採用封包的 `rxTime`。`rxTime` 來自節點時鐘，實測可能落後數秒，未校時的節點甚至為 0；與送出訊息使用的服務時鐘混用會使排序錯亂。代價是服務停機期間節點暫存、重新連線後才收到的訊息，時間會記為服務收到的時刻。
- 發送訊息時固定要求 ACK（`wantAck`），由韌體負責重送。`AckTracker` 監聽 `meshtastic.receive.routing` 事件，依 `requestId` 對應送出的封包，並短暫保留結果，避免 ACK 早於等待開始而遺失。
- 送達狀態：閘道節點自身回報的無錯誤 routing 表示已聽到鄰居轉發（`relayed`）；來自目的節點的 routing 表示已送達（`delivered`）；帶有錯誤原因者為 `failed`；逾時未收到為 `no_ack`。廣播訊息以 `relayed` 為最終狀態。多跳時 ACK 可能要數十秒才回來，晚於呼叫端的等待時間；結果仍可能改變者（`no_ack`，或 DM 只到 `relayed`）由 `MessageService` 的背景工作繼續等，送出後 5 分鐘內到達的 ACK 或錯誤仍寫回訊息紀錄。
- 訊息文字上限為 150 bytes（UTF-8）。Meshtastic App 允許 200 bytes，但封包越長佔用頻道越久，在訊號弱或忙碌的 mesh 上越容易因碰撞或衰減遺失，因此取較保守的值。

### 6-2 診斷請求

- `telemetry_request` 與 `traceroute` 不使用 SDK 的 `sendTelemetry`、`sendTraceRoute`（兩者會阻塞等待並將結果印到標準輸出），改以 `sendData` 送出 `wantResponse` 請求，由 `ResponseTracker` 依 `requestId` 等待回應。
- `ResponseTracker` 同時處理 ACK 與模組回應：routing 錯誤視為失敗；回應須來自目標節點且事件主題相符。SDK 於解碼結果中附加的 protobuf 物件（`raw`）在保存前移除。
- 請求使用目標節點在 NodeDB 中被聽到的 channel；traceroute 的 hop limit 取閘道節點 LoRa 設定。
- 等待回應預設 35 秒，Agent 可用 `timeout_seconds` 拉長。實測在 SHORT_*、MEDIUM_* 預設下回應通常 30 秒內到達，超過 30 秒仍未到達的幾乎不會再到；LONG_* 預設每一跳的空中時間長得多，工具說明提示 Agent 視情況拉長。
- traceroute 的 SNR 由韌體以 dB×4 回報，-128 表示未知；無法辨識的轉發節點（`0xFFFFFFFF`）顯示為 `unknown`。
- 訊息與所有主動請求（telemetry、traceroute、node info、位置、鄰居資訊）共用同一個速率限制器，同一閘道節點的發送額度合併計算。
- 韌體的 client API（`PhoneAPI::handleToRadioPacket`，2.7.15 起確認）會丟棄距上一個 traceroute 不到 30 秒的 traceroute，以及距上一個 telemetry 不到 10 秒的 telemetry 封包；丟棄時沒有能對應到請求的錯誤，只會表現為沒有回應。`FirmwarePacer` 依閘道節點與種類排隊，等到間隔（再加 2 秒餘裕）後才送出，等待秒數以 `waited_seconds` 回報。`elapsed_seconds` 從送出那一刻起算，不含這段等待，所以仍代表 mesh 的回應時間。被拒絕、沒有送出的請求不影響下一個請求的時間。
- 每次主動請求都寫入 `probes`，不論有無回應：結果、錯誤原因、去程與回程跳數、路徑上最低的 SNR（traceroute），以及完整路徑、telemetry 數值或其他請求的回覆內容。稽核紀錄只表示送出過，成功率要從這裡計算；`watch_list` 以此回報各節點時窗內的 traceroute 次數與回應次數，不計沒有送出的請求。
- 其他主動請求（F-40～F-42）與 telemetry、traceroute 走同一套流程（`DiagnosticsService` 的送出、等待、記錄），各請求只提供封包內容與回覆解析。做法比照官方 Android App（`CommandSenderImpl`）：

  | 工具 | port | 請求內容 | 回覆的事件主題 | 韌體條件（2.7.26） |
  |---|---|---|---|---|
  | `telemetry_request` | `TELEMETRY_APP` | 只設定所要類別的空子訊息，例如 `health_metrics` | `telemetry` | 各類別由對應模組回覆；健康感測只在接有 MAX30102 或 MLX90614 時存在 |
  | `telemetry_request`（`pax`） | `PAXCOUNTER_APP` | 空的 `Paxcount` | `paxcounter` | 只有啟用 paxcounter 的 ESP32 節點 |
  | `nodeinfo_request` | `NODEINFO_APP` | 閘道節點自己的 `User` | `user` | 5 分鐘內送過自己的 NodeInfo、或頻道使用率超過 40% 即略過 |
  | `position_request` | `POSITION_APP` | 只帶 `time` 的 `Position`，背景優先序 | `position` | 3 分鐘內回覆過即略過（`LOST_AND_FOUND` 除外） |
  | `neighborinfo_request` | `NEIGHBORINFO_APP` | 空的 payload | `neighborinfo` | 需啟用 neighbor info 模組；2.7.15 沒有回覆功能，2.7.26 有，3 分鐘內回覆過即略過 |

  - 對方沒有任何模組處理該請求時（例如沒有啟用 neighbor info），韌體回 `NO_RESPONSE`，結果為 `failed`；模組因節流略過時（`ignoreRequest`）沒有任何回覆，結果為 `no_response`。工具說明需提醒兩者的差別。
  - 韌體的 client API 對 `POSITION_APP` 與 `TELEMETRY_APP` 同樣有 10 秒間隔（`PhoneAPI::handleToRadioPacket`），`FirmwarePacer` 新增 `position` 種類；`NODEINFO_APP`、`NEIGHBORINFO_APP`、`PAXCOUNTER_APP` 沒有間隔限制，不排隊。
  - `nodeinfo_request`：對方把請求中的 `User` 存入自己的 NodeDB（`NodeInfoModule::handleReceivedProtobuf`），所以是雙向交換；韌體不會改寫 client 送出的 NodeInfo 內容，因此請求一律以閘道節點 NodeDB 中自己的紀錄組成，不接受呼叫端指定。對方在 5 分鐘內送過自己的 NodeInfo、或頻道使用率超過 40% 時不回覆。閘道節點韌體只保留第一次學到的公鑰（`NodeDB::updateUser`），回覆帶著不同公鑰時不會更新，但 SDK 的副本會先被改成新公鑰；因此在送出前讀取已保存的公鑰，結果以 `public_key_status`（`same`、`new`、`differs`）標示，`differs` 時提示以 `node_add` 取代（需確認）。NodeDB 中沒有的節點可用 `!id` 指定，以 channel 0 送出（5-11 重新產生金鑰後的恢復流程）。已保存公鑰而回覆的公鑰不同或沒有公鑰時，韌體整份丟棄該 NodeInfo，服務因此把 SDK 副本中該節點的使用者資訊還原為送出前的內容，讓 `node_list` 與 `node_add` 看到的與節點一致。
  - `position_request`：手機送出的位置會被韌體依 channel 精度處理，送出 0,0 會被當成真的座標，因此請求只帶服務時鐘的 `time`。目標節點把只有時間的位置當成校時封包（`NodeDB::updatePosition`），只更新閘道節點紀錄的時間，不覆蓋其位置；若請求走主要 channel，目標節點在時鐘品質較低時也會採用這個時間。單播請求不會交給閘道節點自己的模組處理（`Router::sendLocal`），閘道節點自己的位置不受影響。回覆的座標已依對方 channel 的精度設定截短，結果附上 `precision_bits`。
  - `neighborinfo_request`：回覆列出對方直接聽到的節點與 SNR，以及對方的廣播間隔；名稱以閘道節點的 NodeDB 對應。
  - 每次請求都寫入 `probes`，`operation` 為 `nodeinfo`、`position`、`neighborinfo`，pax 與健康感測沿用 `telemetry` 並以 `telemetry_type` 區分。這些不影響 `watch_list` 的 traceroute 統計。
- 批次探測（C-7）：`probe_start` 解析目標節點（明確清單，或 `watched=true` 取該閘道節點的監看名單；不在 NodeDB 的節點與閘道節點自身列為 skipped），寫入 `probe_jobs` 後立即回傳 job id，由 `ProbeJobService` 的背景工作逐一呼叫同一套診斷流程。速率限制不足時工作會等待而不是失敗。每個閘道節點同時只有一個工作；工作執行中再次 `probe_start` 會回錯誤並指出執行中的 job id，因此重試啟動不會送出第二批。`probe_cancel` 只中斷尚在等待輪到的請求，已送出的請求會等到回應或逾時，結果照常保存；其餘節點記為 `not_sent`。移除閘道節點時取消其工作；服務重新啟動時，仍標示為執行中的工作改為 `interrupted`。

### 6-3 稽核紀錄

- 會變更節點狀態、在 mesh 上發送或變更閘道節點清單的操作，無論成功、失敗或被拒絕，都寫入 `audit_log`。匯出 channel URL 雖不變更節點，但會取出金鑰，同樣記錄。
- 操作者為通過驗證的 token 名稱，由認證 middleware 寫入 ASGI scope，工具透過 request context 取得。
- 稽核紀錄的參數不包含訊息內容，只記錄長度。

### 6-4 監看名單與歷史樣本（W-1～W-6）

查詢類工具只回報節點目前的狀態，position、telemetry、nodeinfo 等封包在更新 SDK 的 NodeDB 副本後即丟棄。監看名單指定少數節點，將這些封包保存下來供趨勢查詢。

- 擷取方式比照訊息（6-1）：`SampleRecorder` 註冊為 EventBridge listener，訂閱 `meshtastic.receive` 之下的 `position`、`user`、`telemetry`、`routing`、`traceroute`、`neighborinfo`，經記憶體佇列寫入資料庫。名單在記憶體保留一份（閘道節點 id、node num）的集合，因為 listener 在事件迴圈上執行，不可存取資料庫；新增與移除時同步更新。
- 閘道節點自身的 telemetry 會以封包形式送達 client，因此把閘道節點本身加入監看名單收得到樣本，`variant` 為 `device` 與 `local_stats`。SDK 收到這類封包時不會更新 NodeDB 中該節點的 `last_heard`，查詢工具回報的 `last_heard` 改由服務自行追蹤（見第 8 節）。
- 樣本時間採服務收到事件的時間，理由與訊息相同（節點時鐘可能落後或未校時）。
- 保存每一個封包，不做間隔壓縮；節點在 client 重新連線時會重送暫存的封包，以（閘道節點、node num、類型、封包 id）的唯一索引去除重複。
- 每筆樣本記錄封包的接收資訊：SNR、RSSI、跳數（`hop_start` 減 `hop_limit`）、channel 與是否經由 MQTT；內容本身以 JSON 存於 `payload`，欄位名為 snake_case。
- 以 JSON 而非一欄一個欄位保存，是為了讓 telemetry 結構隨韌體演進時不需要資料遷移（W-5）：新增的感測器欄位會自動一起保存，某項指標在 telemetry 類別之間搬移後，以欄位名查詢的結果仍然連續。`kind` 記錄封包類型，`variant` 記錄 telemetry 的類別（`device`、`environment`、`power`、`air_quality`、`local_stats` 等），查詢時 `variant` 只用於篩選，不決定欄位位置。
- 保留天數為 `storage.watch_retention_days`（預設 90），與訊息共用同一個定期清除迴圈。體積估算：一顆節點每 15 分鐘一次 position、每 30 分鐘一次 telemetry，約為每天 150 列、90 天 3 至 4 MB；每分鐘都有封包的節點 90 天約 30 MB。閘道節點自身屬於後者，實測其 device telemetry 每分鐘一次、約每天 1600 列；間隔取決於節點自身的 telemetry 設定，不是固定值。
- 磁碟成本以寫入量而非體積為主：每筆樣本各自 commit，SQLite 為資料表與每個索引寫入完整頁面，因此一列 200 位元組的資料實際付出數十 KB 的寫入。保留天數只限制檔案大小、不減少寫入量，在以 SD 卡開機的裝置上，控制名單長度才是有效的手段。
- 查詢工具 `watch_history` 有兩種模式：指定欄位時回傳時間序列與統計摘要（最小、最大、平均、首末值與變化量），序列會依查詢範圍分桶，點數有上限；未指定欄位時回傳原始樣本，筆數同樣有上限，避免大量資料灌入 Agent。
- 監看名單項目屬於閘道節點，移除閘道節點時一併刪除；已保存的樣本保留至過期，不隨之刪除（與訊息的處理方式一致）。

### 6-5 事件通知（E-1～E-13）

- 新訊息來源：`MessageRecorder` 寫入成功後，把帶有訊息 id 的紀錄發布給 `MessageFeed`。節點重新連線時重送的封包被唯一索引擋下（`insert_message` 回傳 `None`），不會發布，因此重複訊息不會觸發通知。`MessageFeed` 的 listener 在事件迴圈上執行，不可阻塞；webhook 派送與對話模式（6-6）都向它註冊。日後的節點警示（E-12）由 `SampleRecorder` 以同樣方式發布。
- 訂閱比對：訂閱在記憶體保留一份，新增、移除時同步更新（同監看名單的做法）。channel 訂閱比對該 channel 收到的廣播訊息；DM 訂閱比對目的為閘道節點自身的訊息，以封包的 `to` 判斷，不看 channel index，可另限定發送節點。
- 合併：同一則訊息對同一個端點只送一則通知。多筆訂閱或對話都符合時，通知中列出所有符合的 `subscription_ids` 與 `chat_ids`。
- token 檢查：只派送給設定檔中仍存在的 token 的端點。token 移除後資料列保留但不派送，日後加回同名 token 即恢復。
- 位址檢查（E-2）：註冊時與每次派送前都解析主機名稱，所有解析結果都必須是公開位址（Python `ipaddress` 的 `is_global`，CGNAT 不算公開位址）。連線時直接連往檢查過的 IP，TLS 仍以原主機名稱送出 SNI 並驗證憑證（`httpx2` 的 `sni_hostname` 擴充），避免檢查之後 DNS 改指向內部位址（DNS rebinding）。不跟隨 redirect，3xx 視為失敗。`webhooks.allow_private_targets` 只放寬位址檢查，不放寬 https。
- 請求格式：`POST`，本文為 JSON，附帶以下 header。
  - `X-Mesh-Node-Event`：事件類型，例如 `message.received`、`ping`。
  - `X-Mesh-Node-Delivery`：通知 id，同一則通知重試時不變，供接收端去重。
  - `X-Mesh-Node-Signature`：`t=<unix 秒>,v1=<hex>`，`v1` 為以端點金鑰對 `<t>.<本文>` 計算的 HMAC-SHA256。接收端應驗證簽章，並拒絕時間差過大（例如超過 5 分鐘）的請求。
  - `Authorization`：只在端點設定了 `authorization` 時送出，值原樣帶上。有些接收端（例如自動化服務的 webhook）不驗證簽章，只認 token，缺少時回應 401 或 403。簽章照常送出。

  ```json
  {
    "event": "message.received",
    "delivery_id": "6f1c2a9e4b7d4e0f",
    "sent_at": "2026-10-30T08:15:02Z",
    "gateway": "home-gw",
    "subscription_ids": [3],
    "chat_ids": [],
    "message": {
      "id": 5912,
      "time": "2026-10-30T08:15:01Z",
      "from_id": "!a1b2c3d4",
      "from_name": "Example Node",
      "to": "broadcast",
      "channel_index": 0,
      "channel_name": "LongFast",
      "text": "hello",
      "snr": 6.25,
      "rssi": -71,
      "hops": 0,
      "via_mqtt": false
    }
  }
  ```

  `message` 的欄位與 `message_list` 回傳的訊息相同，另加 `channel_name`（範例省略了 `direction` 與值為空的欄位）。日後的事件類型使用自己的內容欄位，外層欄位不變（E-11）。
- 重試（E-7）：每次請求逾時 10 秒。連線錯誤、逾時、5xx 與 429 才重試，共嘗試 4 次（立即、10 秒、1 分鐘、5 分鐘後）；其他 4xx 表示端點拒收，不重試。每則通知各自重試，因此到達順序不保證，接收端以訊息 id 或時間排序。每個端點同時進行的請求數上限為 4，待送（含等待重試）的通知上限為 200 則，超過的直接記為失敗，避免端點長時間離線時記憶體持續增加。待送通知只存在記憶體，服務重啟時遺失。
- 結果記錄：每則通知的最終結果寫回 `webhook_endpoints`（最近派送時間、HTTP 狀態或錯誤、連續失敗次數，成功時歸零），`webhook_status` 據此標示有問題的端點，訂閱本身不停用。放棄的通知寫入 `webhook_failures`（時間、事件、訊息 id、嘗試次數、最後的 HTTP 狀態或錯誤），保留 `storage.webhook_failure_retention_days` 天（預設 7），與訊息共用定期清除迴圈。
- 測試事件（E-3）：`webhook_set` 送出 `ping` 事件，不重試，未回應 2xx 即拒絕，並回傳狀態碼或錯誤。更換端點時，新端點通過測試後才取代舊端點，失敗時舊端點維持不變。
- 金鑰：長度 16 至 256 字元。簽章需要原值，因此以明文存於資料庫（與 `config_backups` 的處理方式相同），任何工具都不回傳。稽核紀錄只記錄 URL 的主機名稱，不記錄路徑、查詢字串與金鑰。
- Authorization 值：選填，最長 1024 字元，不得空白，也不得含換行等控制字元（避免注入其他 header）。與金鑰同樣以明文存於 `webhook_endpoints.authorization`，任何工具都不回傳，`webhook_status` 只標示是否有設定，稽核紀錄只註明有帶 Authorization。再次呼叫 `webhook_set` 而不帶此值時即移除。
- 工具：`webhook_set`、`webhook_remove`、`webhook_subscribe`、`webhook_unsubscribe` 為一般寫入，寫入稽核紀錄；這些工具只改變服務自身的狀態，不受閘道節點唯讀限制。`webhook_status`、`webhook_failures` 為讀取。所有工具都只作用於呼叫者自己的 token（E-10）。尚未註冊端點時，`webhook_subscribe` 回傳錯誤並提示先呼叫 `webhook_set`。
- 移除閘道節點時，透過與監看名單相同的清除掛勾刪除其訂閱（E-13）。

### 6-6 對話模式（E-20～E-24）

- 工具：`chat_start`、`chat_send`、`chat_wait`、`chat_stop`、`chat_list`。
- 對話狀態只存在記憶體：chat id（隨機產生）、所屬 token、閘道節點、對象（channel index，或 DM 對象的 node num 與送出時使用的 channel index）、送達方式、讀取位置與最後活動時間。服務重啟後對話失效，工具回傳 `chat_not_found` 並提示重新開啟。每個 token 同時最多 5 個對話。
- 讀取位置以訊息 id 表示。新訊息一律從 `messages` 查詢（id 大於讀取位置且符合對象），記憶體不另存訊息內容。channel 對話取該 channel 收到的廣播訊息，DM 對話取該節點傳給閘道節點的訊息。
- `chat_start` 回傳最近 10 則對話中的訊息（含送出的）作為前情，讀取位置設在資料庫中最新的訊息。
- `chat_wait`：若已有新訊息或送達失敗（`failed`、`no_ack`）就立即回傳；否則等待 `MessageFeed` 喚醒此對話，或等到逾時（預設 60 秒，上限 300 秒）。成功的送達狀態（`relayed`、`delivered`）不會單獨讓等待結束，留到有訊息或逾時時一併回傳：實機上每則訊息送出後約 1 秒就會有轉發狀態，若因此回傳，Agent 每送一則就要多呼叫一次。逾時回傳空的 `messages`，不算錯誤。
- 送達方式：`chat_start` 的 `delivery` 為 `auto`（預設）、`webhook` 或 `poll`。`auto` 在呼叫者已註冊端點時採 `webhook`，否則採 `poll`；指定 `webhook` 但沒有端點時回傳錯誤。`webhook` 模式下，符合的訊息併入 6-5 的通知（`chat_ids`），訊息抵達時先標記為推送中，端點回應 2xx 後才記錄該訊息已送達此對話；`chat_send`、`chat_wait` 回傳時略過推送中與已送達的訊息，推送放棄（包含端點在重試期間被移除）時交還給工具取回，因此不會遺漏（E-22）。推送中超過 10 分鐘仍無結果（長於所有重試的總時間）的訊息同樣交還給工具，避免通知在佇列中被丟棄時訊息永遠不被取回。讀取位置只會越過已回傳或已推送的訊息。對話期間端點被移除時，對話改為 `poll`，並在下一次工具回傳時說明。
- `chat_send`：閘道節點唯讀時拒絕。文字依 UTF-8 切成每段不超過 150 bytes，不切斷字元，優先在空白或標點（含全形標點）處切開；切成多段時，每段開頭加上 `(1/3) ` 這類編號，讓收訊方看得出是否漏收，編號算在 150 bytes 內；單次最多 5 段，超過即拒絕，避免一次呼叫占用過多 airtime。各段依序沿用 `message_send` 的發送流程（各自通過速率限制，寫入訊息紀錄與稽核）。工具本身不等最後一段的 ACK，但下一段要等前一段被聽到（第一跳鄰居轉發、對方 ACK 或錯誤，最多等 10 秒），且距前一段至少 8 秒才送出。LoRa 無法邊發邊收，連續送出時，鄰居轉發前一段的期間聽不到下一段；剛聽到轉發就送，也可能撞上鄰居接著發出的封包，例如 bot 對前一段的回覆。實機上前一段送出後約 2 秒再送的下一段多次遺失，間隔 6 秒以上則都送達。DM 不等端到端 ACK，因為多跳時 ACK 可能要數十秒，而只要閘道附近的空中已經空出來即可。對話的送達狀態由背景工作最多等 120 秒。送達狀態由背景工作等到 ACK 或逾時後寫回訊息紀錄，於下一次 `chat_send`、`chat_wait` 回傳。中途遇到速率限制時停止，回傳已送出的段數與尚未送出的內容（E-23）。
- 送出的訊息不推送給 webhook，送達狀態只經由工具回傳。
- 閒置結束：送出或收到訊息才算活動，`chat_wait` 的呼叫本身不算，因此無人回應時 Agent 不會無限輪詢下去。超過 30 分鐘沒有活動即結束對話，等待中的 `chat_wait` 也在此時返回；之後的工具呼叫回傳結束原因。移除閘道節點時，一併結束其對話。已結束的對話保留 1 小時供 `chat_list` 與後續呼叫說明原因，之後移除。
- 工具風險：`chat_send` 為一般寫入（在 mesh 上發送）。其他工具只改變服務記憶體中的對話狀態，列為讀取，不寫入稽核紀錄。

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
    restart: unless-stopped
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
  expose_channel_keys: false

discovery:
  max_scan_prefix: 22
  scan_concurrency: 64
  connect_timeout_seconds: 1.5

webhooks:
  allow_private_targets: false

remote_admin:
  reply_timeout_seconds: 90
  command_wait_seconds: 30

storage:
  path: /data/mesh-node-mcp.db
  message_retention_days: 30
  watch_retention_days: 90
  webhook_failure_retention_days: 7
  arrival_retention_days: 7
  probe_retention_days: 90

logging:
  level: INFO
  format: text
```

## 8. MCP 介面設計原則

- 工具名稱採 `領域_動作` 形式，例如 `gateway_list`、`node_get_info`、`message_send`。
- 工具名稱、描述與參數說明使用英文，描述中註明風險等級與副作用。
- 所有需要指定節點的工具都帶 `gateway` 參數；一般工具操作閘道節點本身，遠端節點以 `remote_*` 工具的 `node` 參數指定（見 5-9）。
- 回傳同時提供 `structuredContent` 與文字區塊。實測的 agent client 只讀文字區塊，因此文字區塊放完整結果，以不含縮排的 compact JSON 呈現，內容與 `structuredContent` 相同。agent 看不到 `outputSchema`，欄位語意（時間為 UTC、null 的意義、101 即外接電源）因此寫在工具描述裡。
- 錯誤以明確的錯誤類型回傳，例如 `gateway_not_connected`、`read_only`、`rate_limited`、`confirmation_invalid`、`confirmation_expired`、`confirmation_mismatch`，並附帶建議的下一步。預期錯誤在 services 層以 `ToolFailure` 表示，工具層轉為 MCP 工具錯誤（`isError: true`），文字格式為 `Error executing tool <工具>: 代碼: 訊息 Hint: 建議`，前綴由 MCP SDK 加上。錯誤碼固定不變，完整列表見 [errors.zh-TW.md](errors.zh-TW.md)；新增錯誤碼時一併補進 `docs/errors.md` 與 `docs/errors.zh-TW.md`，測試會檢查兩份文件涵蓋原始碼中的所有錯誤碼。
- 查詢類工具只讀取 SDK 已保存在記憶體中的狀態（NodeDB、連線時取得的設定），不在 mesh 上發送封包。NodeDB 由 SDK 讀取執行緒持續更新，讀取時在 worker 執行緒上複製一份快照。
- SDK 的 NodeDB 有兩份索引：`nodes`（以 user id 為鍵）只收連線時的 NodeDB 與 NodeInfo 封包帶來的節點；先以其他封包被聽到的節點只存在 `nodesByNum`，並帶有 SDK 自行產生的 user（`Meshtastic xxxx`、`hwModel` 為 `UNSET`）。快照以兩者聯集為準，並移除這類自行產生的名稱，因此這些節點也能列出、以 id 指定，名稱顯示為空。
- SDK 只在收到文字與 NodeInfo 封包時更新節點的 `lastHeard`、`snr` 與 `lastReceived`，只送 position、telemetry 的節點看起來會像好幾個小時沒聲音。`HeardTracker` 註冊為 EventBridge listener，記錄每個閘道從每個節點收到的最後一個封包（不分類型）：時間、SNR、跳數與是否經由 MQTT。時間取封包的 `rxTime`，與 NodeDB 的 `lastHeard` 同樣是閘道節點的時鐘；封包沒有 `rxTime` 時改用服務時間。封包沒有 SNR 或可用的跳數時保留先前的值，規則與韌體 `NodeDB::updateFrom` 相同。節點摘要以時間較新的一方為準，因此重新連線後 NodeDB 帶來的較新資料仍會採用。只保存在記憶體，每個閘道最多 5000 個節點，移除閘道時一併清除；服務重新啟動後回到連線時 NodeDB 的資料。`HeardTracker` 同時記錄每個節點各 telemetry 群組最近一次收到的時間，`telemetry_get` 以 `updated_at` 回報；沒有紀錄的群組代表值來自服務連線之前，年齡不明。
- NodeDB 的 `via_mqtt` 只代表最後一包，節點偶爾經 MQTT 轉送一包就會翻轉。`ArrivalIndex` 註冊為 EventBridge listener，把收到的每個封包依閘道節點、節點、10 分鐘桶與路徑（無線電或 MQTT）計數，先在記憶體累計，每分鐘以單一交易寫入 `arrival_buckets`，寫入量與封包速率無關，當機最多損失最近一分鐘。`node_list` 以時窗（`heard_within_minutes`，預設為整個保留期）內的次數把節點分為只走無線電、只走 MQTT、兩者皆有與無紀錄；時窗取整到桶邊界，索引資料未涵蓋整個時窗時 `path_window.complete` 為 false，數字只是下限。桶以服務收到封包的時間決定。閘道節點在沒有用戶端連線時只暫存少數封包，重新連線時一次送出（實測斷線兩分鐘只補送四包，rxTime 早了 54 到 96 秒），這些封包會算進重新連線那一格；已經送過的封包不會重送，所以不會重複計數。移除閘道時一併清除。
- channel 資訊只回傳金鑰類型（`none`、`default_key`、`default_key_variant`、`aes128`、`aes256`），不回傳金鑰與 channel URL；變更預覽中金鑰不同但類型相同時標示為「different key」。
- `channel_url_export` 回傳的 URL 含有金鑰（S-8 預設不回傳），只有設定 `safety.expose_channel_keys: true` 時才註冊。
- 變更類工具回傳相同格式：`status`（`applied`、`no_change`、`confirmation_required`）、`risk`、`summary`、`changes`（目前值與新值）、`warnings`（例如節點可能重新開機）與 `detail`。

## 9. 容器與部署

| 項目 | 設計 |
|---|---|
| 映像檔 | `ghcr.io/<owner>/mesh-node-mcp`，標籤依 SemVer（`1.2.3`、`1.2`、`1`、`latest`） |
| 執行帳號 | 非 root 帳號，加入 `dialout` 群組；host 裝置群組 ID 不同時，以 compose `group_add` 調整 |
| Volume | `/config`（唯讀，設定檔）、`/data`（資料庫） |
| Port | 8080（可調整） |
| healthcheck | 服務定期寫入容器內狀態檔，`HEALTHCHECK` 執行 `mesh-node-mcp healthcheck` 讀取。只反映服務本身是否正常；閘道節點離線不會使容器變成 unhealthy，以免節點離線時容器被反覆重啟 |
| compose 範本 | `compose.yaml`（TCP 或指定序列埠裝置）；`compose.serial-detect.yaml` 為疊加在 `compose.yaml` 上的覆寫檔（掛載 `/dev` 並以 `device_cgroup_rules` 只允許 ttyUSB、ttyACM，僅 Linux） |
| 授權檔案 | 映像檔內 `/licenses` 放置本專案 MIT 授權、GPL-3.0 全文、第三方授權清單與各套件授權全文；OCI label `org.opencontainers.image.licenses="MIT AND GPL-3.0-only"` |
| 發佈 | 推送 `v*.*.*` tag 時 GitHub Actions 檢查 tag 與 `pyproject.toml` 版本一致、跑測試，再建置 amd64、arm64 映像檔推送至 GHCR。`docker/metadata-action` 預設以 repository 的授權（MIT）產生 label，因此在 workflow 中覆寫為 `MIT AND GPL-3.0-only` |

### 9-1 第三方授權清單（L-3～L-6）

- `scripts/gen_third_party_licenses.py` 只用標準函式庫，在映像檔建置階段以 `/app/.venv` 的 Python 執行，因此清單內容就是映像檔實際安裝的執行期套件（Linux 平台的依賴，與開發機不同）。
- 輸出不含時間與路徑，amd64 與 arm64 結果相同。Dockerfile 的 `third-party-licenses` stage 匯出清單，CI 比對 repository 中的 `THIRD_PARTY_LICENSES`，不一致即失敗。
- 授權不在允許清單（MIT、BSD、Apache-2.0、MPL-2.0、PSF-2.0 等），或 GPL 出現在 `meshtastic` 以外的套件時，建置失敗。metadata 沒有 SPDX 識別碼的套件（`protobuf`、`pyserial`）在腳本中對照原始碼的授權檔指定。
- 套件未附授權全文時（`pyserial`），全文取自對應版本的原始碼，存於 `licenses/fallback/<套件名稱>/`。
- `meshtastic` 的原始碼位置標示為 GitHub 上與版本相同的 tag。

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
│   │   ├── handshake.py         # stream API 最小握手，只讀取節點身分
│   │   ├── serial_ports.py      # 列出與探測序列埠
│   │   ├── network_scan.py      # 私有網段 TCP 掃描
│   │   └── usb_ids.py           # 常見 Meshtastic 板子的 USB ID
│   ├── services/
│   │   ├── audit.py             # 稽核紀錄
│   │   ├── diagnostics.py       # 主動請求：telemetry、traceroute、node info、位置、鄰居資訊
│   │   ├── pacing.py            # 依韌體限制排定 traceroute、telemetry 與位置請求的送出間隔
│   │   ├── probes.py            # 批次探測與遠端讀回的背景工作
│   │   ├── discovery.py         # 探索結果、使用中檢查與稽核
│   │   ├── responses.py         # 依 requestId 對應 ACK 與回應
│   │   ├── operations.py        # 變更流程（唯讀、差異、確認、稽核）
│   │   ├── access.py            # 在閘道節點 worker 上執行並轉換錯誤
│   │   ├── registry.py          # 服務集合，供 MCP 工具註冊使用
│   │   ├── protobuf.py          # protobuf 轉換輔助
│   │   ├── admin.py             # 送 AdminMessage 給閘道節點並確認回覆
│   │   ├── remote_admin.py      # 經閘道節點送 PKI AdminMessage 給遠端節點、session passkey
│   │   ├── remote.py            # 遠端探測、設定與連線狀態查詢、校時、最愛清單與影子清單
│   │   ├── remote_config.py     # 遠端設定、owner、固定座標、忽略清單、channel、金鑰、重新開機
│   │   ├── gateways.py
│   │   ├── gateway_admin.py     # 新增、移除並保存動態閘道節點
│   │   ├── nodes.py
│   │   ├── messages.py
│   │   ├── watch.py              # 監看名單、樣本擷取與歷史查詢
│   │   ├── webhooks.py          # webhook 端點、訂閱與派送
│   │   ├── webhook_transport.py # webhook URL 與位址檢查、簽章、送出
│   │   ├── chat.py              # 對話模式
│   │   ├── node_config.py       # 讀取與匯出設定
│   │   ├── node_settings.py     # owner、config 區段、固定座標、最愛與忽略、新增與刪除節點
│   │   ├── security_keys.py     # 重新產生與設定金鑰對
│   │   ├── backups.py           # 設定快照與還原
│   │   ├── channels.py          # 讀取 channel
│   │   ├── channel_admin.py     # 新增、修改、刪除 channel 與 channel URL
│   │   └── device_actions.py    # reboot、shutdown、factory reset、NodeDB reset、校時、連線狀態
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
│           ├── watch.py
│           ├── webhooks.py
│           ├── chat.py
│           ├── config.py
│           ├── settings.py
│           ├── security.py
│           ├── remote.py
│           ├── remote_config.py
│           ├── backups.py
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
├── docs/                        # 需求、架構、部署指南（中英文）
├── licenses/
│   ├── GPL-3.0.txt
│   └── fallback/                # 套件未附的授權全文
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
| 容器內無 udev 時，`pyserial` 能否取得 USB VID/PID；`compose.serial-detect.yaml` 在 Linux 上的熱插拔行為 | DSC-1 |
| OrbStack 轉接的 USB 序列埠在容器內的裝置路徑 | 部署文件 |
| meshtasticd 模擬器映像檔能否用於 CI | 整合測試 |
| 常見 MCP client 對單次工具呼叫的逾時預設，是否容許 `chat_wait` 的 300 秒上限 | 6-6、部署文件 |
| 韌體是否容許中間有 `DISABLED` 的 channel（遠端刪除不前移後面的 channel） | 5-11 |
| 2.7.15 的重新開機條件是否與 2.7.26 相同（`expect_restart` 依 2.7.26 推算） | 5-11 |
| 遠端節點重新開機後多久能回覆 get 請求（讀回工作在 60 秒後開始） | 5-11 |
| 遠端重新產生金鑰後，節點是否主動廣播新的 NodeInfo | 5-11 |
