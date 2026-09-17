# 功能需求清單

本文件定義 mesh-node-mcp 的功能範圍與版本規劃。

優先順序標記：

- **v1**：第一個正式版本，涵蓋本機直連節點的查詢、訊息、設定、探索與安全保護。
- **v2**：加入透過 mesh 的遠端節點管理。
- **後續**：已納入規劃，但不排入 v1、v2。

---

## 0. 定位與範圍

| # | 項目 |
|---|---|
| 0-1 | 目的：將繁複的 meshtastic CLI 設定操作，轉由 AI Agent 代為執行，包含查詢節點狀態、設定節點、下達指令，以及透過指定節點管理遠端節點。 |
| 0-2 | 對外介面僅有 MCP，不提供 REST API 或 Web UI。 |
| 0-3 | 不綁定特定 AI 廠商，任何支援 MCP 的 Agent 皆可串接。 |
| 0-4 | 底層直接使用官方 `meshtastic` Python 套件（`SerialInterface` / `TCPInterface`），不包裝 CLI、不解析 CLI 文字輸出。 |
| 0-5 | 以 Docker 容器發佈，目標使用者包含非技術背景者，安裝與升級流程需盡量簡單。 |
| 0-6 | 以開源為目標，場域相關參數不寫死於程式中，一律透過設定檔或範本提供。 |

## 1. 容器與部署（D）

| # | 需求 | 優先 |
|---|---|---|
| D-1 | 發佈預先建置的映像檔（GHCR 或 Docker Hub），支援 amd64 與 arm64。 | v1 |
| D-2 | 提供 `docker-compose.yml` 範本，修改少數欄位即可 `docker compose up -d` 啟動。 | v1 |
| D-3 | 升級流程為 `docker compose pull && docker compose up -d`；設定與資料存放於 volume，升級不遺失。 | v1 |
| D-4 | 支援 TCP（port 4403，建議優先使用）與 USB/Serial 兩種連線方式。 | v1 |
| D-5 | 文件說明各平台 USB passthrough 現況：Linux 原生支援；macOS 需使用 OrbStack（Docker Desktop 不支援）；Windows 需使用 usbipd-win。建議使用 `/dev/serial/by-id/...` 路徑以避免裝置編號變動。 | v1 |
| D-6 | 容器 healthcheck 反映服務與各閘道節點連線狀態。 | v1 |
| D-7 | 不支援 BLE 連線，未來再評估。 | 不做 |

## 2. 多節點連線管理（C）

| # | 需求 | 優先 |
|---|---|---|
| C-1 | 可同時管理多個直連節點（以下稱「閘道節點」），每個閘道節點具備別名。 | v1 |
| C-2 | 設定檔（YAML）中宣告的閘道節點為固定節點，容器啟動時自動連線，不可透過 MCP 移除。 | v1 |
| C-3 | 可透過 MCP 新增、移除閘道節點；新增的節點持久化於資料 volume，重啟與升級後保留。 | v1 |
| C-4 | 服務常駐並維持長連線；斷線時以指數退避自動重連，並回報連線狀態。 | v1 |
| C-5 | 每個閘道節點擁有獨立的指令佇列，同一節點的操作序列化執行，不同節點之間互不阻塞。 | v1 |
| C-6 | 將 Meshtastic 的非同步 pubsub 回應轉換為 MCP 一問一答語意，各類操作設定合理 timeout。 | v1 |
| C-7 | 耗時操作提供非同步工作模式：先回傳 job id，由 Agent 後續查詢結果。 | v2 |
| C-8 | 韌體最低支援版本為 2.7.15。低於此版本的節點允許連線，但僅開放查詢類工具，寫入類工具一律拒絕，並回傳目前版本與升級建議。 | v1 |

## 3. 節點探索（DSC）

| # | 需求 | 優先 |
|---|---|---|
| DSC-1 | 列出容器內可見的序列埠，依 USB VID/PID 標記疑似 Meshtastic 的裝置（例如 CP210x、CH340、ESP32-S3 原生 USB、nRF52）。此步驟不開啟序列埠。 | v1 |
| DSC-2 | 對 Agent 明確指定的序列埠進行握手，讀取節點名稱、硬體型號與韌體版本以確認身分。 | v1 |
| DSC-3 | 掃描 Agent 指定的 IP 網段（CIDR）上的 TCP 4403，對有回應的位址進行握手確認。 | v1 |
| DSC-4 | 掃描限制：僅允許私有網段；單次範圍上限預設 /22（可設定）；限制並行數與 timeout。 | v1 |
| DSC-5 | 探索僅回報結果，不自動加入；由 Agent 另行呼叫新增閘道節點工具。 | v1 |
| DSC-6 | 透過 mDNS（`_meshtastic._tcp`）探索節點。 | 後續 |

限制說明（需寫入使用者文件）：

- 容器只看得到有對應進容器的裝置。若要偵測熱插拔的 USB 裝置，compose 需掛載 `/dev` 並設定 `device_cgroup_rules`，此方式僅適用 Linux。compose 範本提供「固定裝置」與「允許偵測」兩種寫法。
- 開啟序列埠可能透過 DTR/RTS 觸發部分 ESP32 板子重新開機，因此 DSC-1 不開啟序列埠，DSC-2 僅在明確指定時執行。
- mDNS 在 Docker bridge 網路下無法運作，需使用 host network（僅 Linux），故以 IP 掃描為主要方式。

## 4. MCP 介面（M）

| # | 需求 | 優先 |
|---|---|---|
| M-1 | 傳輸層採用 Streamable HTTP，Agent 可從其他主機連線。 | v1 |
| M-2 | 支援 stdio 傳輸模式。 | 後續 |
| M-3 | 以 Bearer token 認證。Tailscale、反向代理等網路層防護由使用者於 host 自行處理，文件僅簡要說明。 | v1 |
| M-4 | 工具分為兩種粒度：低階查詢／操作工具，以及高階設定範本工具（見 F-30）；不將 CLI 參數逐一展開為工具。 | v1 |
| M-5 | 工具名稱與描述使用英文；專案文件提供中英文版本。 | v1 |
| M-6 | 工具以 `gateway` 參數指定閘道節點，並保留選填的 `target_node` 參數（未指定時操作閘道節點本身；v2 起可指定遠端節點）。 | v1 |

## 5. 功能（F）

### 5-1 查詢類

| # | 需求 | 優先 |
|---|---|---|
| F-1 | 列出所有閘道節點及其連線狀態、韌體版本、是否為唯讀（見 C-8）。 | v1 |
| F-2 | 查詢節點資訊：owner、硬體型號、韌體版本、role、電量、channel utilization。 | v1 |
| F-3 | 列出 NodeDB 中的節點：SNR、hops、last heard、位置、是否為最愛。 | v1 |
| F-4 | 讀取 channel 設定，PSK 預設遮蔽。 | v1 |
| F-5 | 讀取 config 與 module config，可指定區段。 | v1 |
| F-6 | 查詢或主動請求 telemetry（裝置、環境）。 | v1 |
| F-7 | 執行 traceroute。 | v1 |
| F-8 | 匯出節點設定為 YAML。 | v1 |

### 5-2 訊息類

| # | 需求 | 優先 |
|---|---|---|
| F-10 | 發送文字訊息至 channel 或指定節點（DM），可選擇等待 ACK。 | v1 |
| F-11 | 服務於背景持續接收封包並保存（緩衝或 SQLite），提供查詢最近訊息的工具。 | v1 |
| F-12 | 發送 waypoint、position。 | 後續 |

### 5-3 設定類

| # | 需求 | 優先 |
|---|---|---|
| F-20 | 設定 owner（長名、短名）。 | v1 |
| F-21 | 設定 role、LoRa（region、preset、hop limit 等）、position／GPS（含固定座標）、power、device、network。 | v1 |
| F-22 | 新增、修改、刪除 channel；匯入與匯出 channel URL。channel URL 含有金鑰，匯出功能預設關閉，由營運者於設定檔開啟（見 S-8）。 | v1 |
| F-23 | 管理閘道節點的最愛與忽略清單。 | v1 |
| F-24 | 設定常用 module config（telemetry、store & forward 等）。 | 後續 |
| F-25 | reboot、shutdown、factory reset、NodeDB reset（高風險操作，見第 6 節）。 | v1 |

### 5-4 遠端管理

| # | 需求 | 優先 |
|---|---|---|
| F-26 | 透過閘道節點對遠端節點發送 AdminMessage（Admin Key 機制）；私鑰保留於閘道節點硬體，服務不接觸。 | v2 |
| F-27 | 查詢閘道節點公鑰，並提供將其加入遠端節點 Admin Key 的操作指引（需現場或直連完成）。 | v2 |
| F-28 | 維護可遠端管理的節點清單（信任狀態、最後成功管理時間）；對未信任節點操作時，明確回報原因與處理方式。 | v2 |
| F-29 | 遠端操作前檢查目標節點韌體版本，低於 2.7.15 時僅允許查詢。 | v2 |
| F-33 | 新增遠端節點最愛清單項目（`set_favorite_node`）。 | v2 |
| F-34 | 移除遠端節點最愛清單項目（`remove_favorite_node`）。 | v2 |
| F-35 | 查看遠端節點最愛清單（影子清單，說明如下）。 | v2 |

F-35 影子清單：

Meshtastic `AdminMessage` 僅提供修改 NodeDB 的指令（set/remove favorite、set/remove ignored、`remove_by_nodenum`、`nodedb_reset`），沒有讀取遠端節點 NodeDB 或最愛清單的指令。因此服務以影子清單提供查看功能：

- 節點曾直連本服務時，記錄其最愛清單快照。
- 透過本服務執行 F-33、F-34 時，同步更新影子清單。
- 回傳結果時一併標示最後一次實際同步的時間與資料來源，並註明透過其他途徑（例如手機 App）所做的變更不會反映於此清單。

### 5-5 設定範本

| # | 需求 | 優先 |
|---|---|---|
| F-30 | 使用者以 YAML 自訂設定範本，透過單一工具套用至指定節點。 | 後續 |
| F-31 | 範本可附帶前置檢查規則（例如最低韌體版本）。 | 後續 |
| F-32 | 提供不含特定場域參數的通用範例範本。 | 後續 |

## 6. 安全與保護（S）

| # | 需求 | 優先 |
|---|---|---|
| S-1 | 每個工具標註風險等級：讀取、一般寫入、高風險。 | v1 |
| S-2 | 高風險操作採兩段式確認：首次呼叫僅回傳預覽與一次性確認碼，帶確認碼再次呼叫才實際執行。適用範圍包含 reboot、shutdown、factory reset、NodeDB reset、變更 LoRa region／preset／頻率、變更 channel PSK、變更 Admin Key。 | v1 |
| S-3 | 寫入前回傳「目前值 → 新值」差異。 | v1 |
| S-4 | 寫入前自動備份節點設定快照，並提供還原工具。 | 後續 |
| S-5 | 稽核紀錄：時間、操作者（token 識別）、目標節點、變更內容、結果。 | v1 |
| S-6 | 可於設定檔中對全域或個別閘道節點啟用唯讀模式，並可停用指定工具。 | v1 |
| S-7 | 對送往 mesh 的操作進行速率限制，避免占用過多 LoRa airtime。 | v1 |
| S-8 | PSK、私鑰等敏感資料預設不回傳給 Agent。 | v1 |

## 7. 非功能需求與開源（N）

| # | 需求 |
|---|---|
| N-1 | 自動化測試：以 mock interface 進行單元測試；視條件以 meshtasticd 模擬器進行整合測試。 |
| N-2 | 日誌輸出至 stdout，等級可調整。 |
| N-3 | 本專案自行撰寫的原始碼採 MIT 授權。執行時依賴的 `meshtastic` Python 套件（含其內附的 protobuf 產生碼）為 GPL-3.0-only，結合後的作品及發佈的容器映像檔依 GPL-3.0 散布。授權說明要求見 7-1。 |
| N-4 | 專案命名避開官方 `meshtastic/meshtastic-mcp`，並遵守 Meshtastic 商標使用規範。 |
| N-5 | CI 自動建置多架構映像檔；README 提供快速上手指南。 |

### 7-1 授權說明要求

| # | 需求 |
|---|---|
| L-1 | `LICENSE` 檔為 MIT 全文，適用範圍為本專案自行撰寫的原始碼。 |
| L-2 | README 設有授權章節，明確說明：(1) 本專案原始碼採 MIT；(2) 本專案執行時依賴 GPL-3.0-only 的 `meshtastic` 套件；(3) 結合後的作品與官方發佈的容器映像檔依 GPL-3.0 散布；(4) 對使用者的實際影響：自行架設與使用不產生額外義務，修改後再散布（含重新發佈映像檔）須遵守 GPL-3.0。 |
| L-3 | 提供 `THIRD_PARTY_LICENSES`（或同等文件），列出執行期依賴套件的名稱、版本、授權與原始碼取得位置。 |
| L-4 | 容器映像檔內附 GPL-3.0 全文與第三方授權清單（例如置於 `/licenses`），並設定 OCI label `org.opencontainers.image.licenses="MIT AND GPL-3.0-only"`。 |
| L-5 | 映像檔中的 `meshtastic` 套件版本固定，文件註明該版本對應的原始碼位置（PyPI sdist 或 GitHub tag）。 |
| L-6 | CI 於建置時自動產生第三方授權清單，並在出現非預期授權時警示。 |
| L-7 | MIT 授權的原始碼檔案中，不得複製 `meshtastic` 套件、`meshtastic/protobufs` 或其他 GPL 專案的程式碼。 |

## 8. 不在範圍內

- REST API 與 Web UI
- BLE 連線
- 韌體燒錄與升級
- MQTT 橋接
- 多使用者／多租戶權限管理（單一部署假設單一管理者）
