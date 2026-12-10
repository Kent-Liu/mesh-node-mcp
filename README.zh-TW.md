# mesh-node-mcp

[English](README.md)

管理 Meshtastic 節點的 MCP（Model Context Protocol）伺服器。服務透過 TCP 或
USB 序列埠與一個或多個節點維持長連線，讓任何支援 MCP 的 AI Agent 查詢節點、
發送訊息、變更設定與尋找新節點，並在過程中加上安全檢查。

底層直接使用官方 `meshtastic` Python 套件，不包裝 CLI；以容器映像檔發佈，
支援 amd64 與 arm64。

- 單一服務可同時連接多個直連節點（閘道節點），各自擁有指令佇列並自動重連
- 查詢類工具使用節點已送來的狀態回答，不在 mesh 上發送封包
- 監看名單保存指定節點送來的資料，可查詢數週的趨勢
- 以 webhook 即時把收到的 channel 訊息或私訊送給 Agent；對話模式讓使用者透過
  Agent 直接與某個 channel 或節點對話
- 可停止單一閘道節點的連線，把節點僅有的 TCP 連線名額交還，不必停掉整個服務
- 信任閘道節點 admin key 的遠端節點，可透過 mesh 確認狀態、逐一讀取設定區段與
  變更最愛清單
- 寫入前列出「目前值 → 新值」差異；高風險變更需要一次性確認碼
- 唯讀模式、停用個別工具、mesh 發送速率限制與稽核紀錄
- 傳輸層為 Streamable HTTP，以 Bearer token 認證

節點韌體需為 2.7.15 以上；較舊的節點仍可連線，但只開放查詢。

## 快速上手

需要 Docker 與 Compose，以及一顆可透過 TCP 連線的節點（Wi-Fi 或乙太網路，
port 4403），或在 Linux 主機上以 USB 連接的節點。

```sh
git clone https://github.com/Kent-Liu/mesh-node-mcp.git
cd mesh-node-mcp

cp config/config.example.yaml config/config.yaml
# 編輯 config/config.yaml：在 gateways 底下把 home-gw 的 host 改成節點的 IP，
# 並刪除 desk-gw（USB 連接的節點則反過來，保留 desk-gw、刪除 home-gw）。

echo "MESH_NODE_MCP_TOKEN=$(openssl rand -hex 32)" > .env
docker compose -f compose/compose.yaml --env-file .env up -d
docker compose -f compose/compose.yaml --env-file .env logs -f
```

每個 `docker compose` 指令都要加 `--env-file .env`，少了它 Compose 會停在
「required variable MESH_NODE_MCP_TOKEN is missing a value」。

MCP 端點為 `http://<主機>:8080/mcp`，`<主機>` 是執行 Docker 的那台機器，`/mcp`
對應 `config.yaml` 的 `server.path`。Client 要填的 token 就是 `.env` 裡的值
（`cat .env`）。

只檢查設定檔、不啟動服務：

```sh
docker compose -f compose/compose.yaml --env-file .env run --rm mesh-node-mcp check-config
```

升級：

```sh
docker compose -f compose/compose.yaml --env-file .env pull
docker compose -f compose/compose.yaml --env-file .env up -d
```

若拉取映像檔失敗（例如還沒有發布任何版本），可在本機用同樣的名稱建置，再執行一次
`up -d`：

```sh
docker build -t ghcr.io/kent-liu/mesh-node-mcp:latest .
```

設定檔從 `config/` 掛載，資料庫（訊息、稽核紀錄、執行期間新增的閘道節點）存放在
`mesh-node-mcp-data` volume，升級後都會保留。

各平台的 USB 序列埠、對外開放方式與疑難排解請見
[docs/deployment.zh-TW.md](docs/deployment.zh-TW.md)。

## 串接 MCP client

在 client 設定端點，傳輸方式選 Streamable HTTP，並以 Bearer token 帶入 token。
設定格式依 client 而異，常見寫法如下：

```json
{
  "mcpServers": {
    "mesh-node": {
      "type": "http",
      "url": "http://192.168.1.20:8080/mcp",
      "headers": { "Authorization": "Bearer <.env 裡的 token>" }
    }
  }
}
```

部分工具要等 mesh 上的回覆：`chat_wait` 最多 300 秒，`remote_*` 的寫入在預設值下
最長約 390 秒。請把 client 的工具呼叫逾時調高，否則服務還在等待時 client 就先放棄了；
時間怎麼算請見 [docs/deployment.zh-TW.md](docs/deployment.zh-TW.md)。

服務本身只提供 HTTP。Agent 在其他機器上執行時，請透過 Tailscale 等 VPN 或具
TLS 的反向代理連線，不要把 8080 port 直接開放到網際網路。

## 工具

風險等級：`read` 不變更任何東西；`write` 會變更節點或在 mesh 上發送，唯讀閘道節點
會拒絕；`dangerous` 可能使節點脫離 mesh 或遺失資料，另需確認碼。部分工具只有特定
欄位屬於高風險，回傳結果會標示該次呼叫的實際風險。

| 工具 | 風險 | 用途 |
|---|---|---|
| `gateway_list` | read | 閘道節點、連線狀態、韌體版本、唯讀原因 |
| `gateway_add` | write | 執行期間新增閘道節點（重啟後保留） |
| `gateway_remove` | write | 移除執行期間新增的閘道節點 |
| `gateway_stop` | write | 關閉閘道節點的連線並維持關閉，把節點讓出來 |
| `gateway_start` | write | 讓已停止的閘道節點重新連線 |
| `node_get_info` | read | owner、硬體、韌體、role、電量、channel utilization |
| `node_list` | read | NodeDB 中的節點：SNR、hops、last heard、電量與供電來源；預設精簡列，並統計時窗內只走無線電、只走 MQTT、兩者皆有的節點數 |
| `telemetry_get` | read | 閘道節點最近收到的 telemetry |
| `telemetry_request` | write | 向節點請求最新 telemetry，包括健康感測與人流計數 |
| `traceroute` | write | 追蹤到節點的路徑 |
| `nodeinfo_request` | write | 與節點交換使用者資訊，並比對對方公鑰與已保存的是否相同 |
| `position_request` | write | 向節點請求位置，不送出閘道節點的座標 |
| `neighborinfo_request` | write | 向節點請求它直接聽到的節點與 SNR |
| `probe_start` | write | 以背景工作對多個節點送 traceroute 或 telemetry 請求 |
| `probe_status` | read | 批次探測工作的進度與各節點結果 |
| `probe_cancel` | write | 停止執行中的批次探測工作 |
| `message_send` | write | 發送文字訊息到 channel 或節點，並追蹤 ACK |
| `message_list` | read | 收到與送出的訊息 |
| `watch_add` | write | 保存某個節點送來的資料，供趨勢查詢 |
| `watch_remove` | write | 停止保存某個節點的封包 |
| `watch_list` | read | 監看中的節點與健康摘要：是否仍在 NodeDB、最後聽到、電量與供電來源、時窗內依路徑的封包數、電量變化與 traceroute 成功次數 |
| `watch_history` | read | 監看節點的歷史：欄位趨勢或原始樣本 |
| `webhook_set` | write | 註冊此 token 的 https 端點、簽章金鑰與選填的 Authorization header |
| `webhook_remove` | write | 移除此 token 的端點與其所有訂閱 |
| `webhook_subscribe` | write | 把某個 channel 或私訊的新訊息送到端點 |
| `webhook_unsubscribe` | write | 取消一筆訂閱 |
| `webhook_status` | read | 此 token 的端點、訂閱與派送狀況 |
| `webhook_failures` | read | 送往此 token 端點、最終放棄的通知 |
| `chat_start` | read | 開始與某個 channel 或節點的對話模式 |
| `chat_send` | write | 在對話中送出使用者的文字，超過單則上限時自動切分 |
| `chat_wait` | read | 等待對話中的回覆 |
| `chat_stop` | read | 結束對話 |
| `chat_list` | read | 此 token 進行中與最近結束的對話 |
| `channel_list` | read | channel 設定，只顯示金鑰類型、不顯示金鑰 |
| `channel_add` | write | 新增 channel |
| `channel_set` | dangerous | 修改 channel |
| `channel_delete` | dangerous | 刪除 channel |
| `channel_url_import` | dangerous | 套用 channel URL |
| `channel_url_export` | read | 含金鑰的 channel URL；需開啟 `safety.expose_channel_keys` |
| `config_get` | read | 讀取 config 與 module config 區段 |
| `config_export` | read | 將節點設定匯出為 YAML |
| `config_set` | dangerous | 變更設定欄位（LoRa、device、position、power、network 等） |
| `node_set_owner` | write | 設定長名與短名，節點會重新開機 |
| `position_set_fixed` | write | 設定固定座標 |
| `position_clear_fixed` | write | 清除固定座標 |
| `node_set_favorite` | write | 加入或移除最愛節點 |
| `node_set_ignored` | write | 忽略或取消忽略節點 |
| `node_remove` | write | 從 NodeDB 刪除單一節點（不含閘道節點自己） |
| `node_add` | dangerous | 以欄位或聯絡人連結在 NodeDB 新增或更新節點；取代已保存的公鑰需確認 |
| `security_regenerate_keys` | dangerous | 要求節點重新產生金鑰對 |
| `security_set_keys` | dangerous | 設定已知的金鑰對，例如韌體更新重置金鑰後還原 |
| `config_backup` | read | 將節點完整設定、金鑰與 channel 備份到服務中 |
| `config_backup_list` | read | 列出已保存的備份 |
| `config_backup_delete` | write | 刪除備份 |
| `config_restore` | dangerous | 將備份寫回同一顆節點，只寫入不同的部分 |
| `device_reboot` | dangerous | 重新開機 |
| `device_shutdown` | dangerous | 關機 |
| `device_factory_reset` | dangerous | 恢復原廠設定 |
| `device_nodedb_reset` | dangerous | 清除節點資料庫 |
| `node_set_time` | write | 以服務的時鐘校正節點時間 |
| `node_connection_status` | read | 節點的 Wi-Fi、乙太網路、藍牙、序列埠連線狀態 |
| `remote_admin_key_info` | read | 閘道節點的公鑰，以及讓遠端節點信任它的步驟 |
| `remote_node_probe` | write | 透過 mesh 確認遠端節點是否接受閘道節點，並取得韌體版本 |
| `remote_node_list` | read | 探測或管理過的遠端節點、信任狀態、最後回覆與錯誤 |
| `remote_config_get` | write | 讀取遠端節點的單一設定區段 |
| `remote_node_set_favorite` | write | 在遠端節點加入或移除最愛 |
| `remote_node_remove` | write | 從遠端節點的 NodeDB 刪除節點 |
| `remote_node_add` | write | 在遠端節點的 NodeDB 新增或更新節點 |
| `remote_node_set_time` | write | 以服務的時鐘校正遠端節點時間 |
| `remote_node_connection_status` | write | 遠端節點的 Wi-Fi、乙太網路、藍牙、序列埠連線狀態 |
| `remote_favorite_list` | read | 服務記錄的遠端節點最愛清單（影子清單） |
| `remote_config_set` | dangerous | 變更遠端節點的 config 或 module config 區段；無線電、電源、角色、管理權限的變更需確認 |
| `remote_node_get_owner` | write | 讀取遠端節點的 owner 名稱與旗標 |
| `remote_node_set_owner` | write | 設定遠端節點的 owner 名稱 |
| `remote_position_set_fixed` | write | 設定遠端節點的固定座標 |
| `remote_position_clear_fixed` | write | 清除遠端節點的固定座標 |
| `remote_node_set_ignored` | write | 在遠端節點忽略或取消忽略某個節點 |
| `remote_channel_list` | write | 列出遠端節點的 channel，每個 channel 一個請求 |
| `remote_channel_add` | write | 在遠端節點新增 secondary channel |
| `remote_channel_set` | dangerous | 變更遠端節點的 channel；改名稱或金鑰需確認 |
| `remote_channel_delete` | dangerous | 刪除遠端節點的 secondary channel，後面的 channel 不前移 |
| `remote_security_regenerate_keys` | dangerous | 讓遠端節點產生新的金鑰對，之後閘道節點重新學到新公鑰 |
| `remote_device_reboot` | dangerous | 重新啟動遠端節點，並確認它回到 mesh |
| `discovery_serial_ports` | read | 列出序列埠並標示疑似 Meshtastic 的裝置 |
| `discovery_serial_probe` | write | 識別序列埠上的節點 |
| `discovery_network_scan` | write | 掃描私有 IPv4 網段上 TCP 4403 的節點 |

探索工具只回報結果，要加入節點請呼叫 `gateway_add`。開啟序列埠可能使部分 ESP32
板子重新開機；透過 TCP 識別節點會中斷該節點目前的 TCP client，因此兩者都列為
寫入。

## 確認碼流程

1. Agent 呼叫高風險工具，例如以 `config_set` 變更 `lora.region`。
2. 服務回傳 `confirmation_required`，附上差異與 120 秒內有效的確認碼。
3. Agent 向你展示差異，取得同意後，以相同參數加上確認碼再呼叫一次。

確認碼綁定 token、工具、閘道節點、參數與預覽的差異，且只能使用一次。所有寫入
操作（包含被拒絕與失敗的）都會寫入稽核紀錄，操作者為 token 名稱。

## 錯誤

失敗的呼叫回傳 `isError: true`，附上固定的錯誤碼、訊息，通常還有 hint，例如
`gateway_not_connected: ... Hint: ...`。所有錯誤碼與處理方式見
[docs/errors.zh-TW.md](docs/errors.zh-TW.md)。

## 設定

[config/config.example.yaml](config/config.example.yaml) 列出所有選項與預設值。
主要區段：

| 區段 | 用途 |
|---|---|
| `server` | 監聽位址、port 與端點路徑 |
| `auth.tokens` | 具名 token；每組指定存放 token 值的環境變數 |
| `gateways` | 啟動時連線的節點（`tcp` 填 `host`／`port`，`serial` 填 `device`），可設 `read_only` 與 `restart` |
| `safety` | 全域 `read_only`、`disabled_tools`、確認碼時效、mesh 速率限制、`expose_channel_keys` |
| `discovery` | 掃描範圍上限（預設 /22）、並行數與逾時 |
| `webhooks` | `allow_private_targets`，僅供本機開發使用 |
| `remote_admin` | `remote_*` 工具等待每則回覆的秒數（預設 90），以及指令等待拒絕的秒數（預設 30） |
| `storage` | 資料庫路徑，以及訊息、監看名單樣本與 webhook 失敗紀錄的保留天數 |
| `logging` | 日誌等級，輸出 `text` 或 `json` |

設定檔中的閘道節點無法透過 MCP 移除，但可以停止與啟動，因為這不變更任何設定。
`restart` 決定非預期斷線後的行為：`unless-stopped`（預設）以指數退避重連，`no`
則維持斷線，直到呼叫 `gateway_start`。透過 MCP 停止的狀態在服務重啟後仍然保留。
列在 `disabled_tools` 的工具，以及開啟 `safety.read_only` 時所有非 read 工具，
都不會註冊，Agent 完全看不到。

## 開發

需要 Python 3.13 與 [uv](https://docs.astral.sh/uv/)。

```sh
uv sync
uv run ruff check
uv run ruff format --check
uv run pyright
uv run pytest
```

實機測試預設略過，指定 TCP 節點才會執行：

```sh
MESH_NODE_MCP_TEST_TCP_HOST=192.168.1.10 uv run pytest tests/integration
```

設計文件：[功能需求](docs/requirements.md)、[系統架構](docs/architecture.md)。

請勿將 `meshtastic` 套件、`meshtastic/protobufs` 或其他 GPL 專案的程式碼複製到本
repository，原因見下方授權說明；請以 import 使用已安裝的套件。

執行期依賴變更時，重新產生第三方授權清單：

```sh
docker build --target third-party-licenses --output type=local,dest=. .
```

## 授權

本專案自行撰寫的原始碼採 [MIT 授權](LICENSE)。

服務執行時會 import [`meshtastic`](https://github.com/meshtastic/python) Python
套件，該套件（包含其內附、由 `meshtastic/protobufs` 產生的 protobuf 程式碼）採
GPL-3.0-only 授權。

兩者結合後的作品依 GPL-3.0-only 散布。本專案發佈的容器映像檔即屬於此結合作品，
授權標示為 `MIT AND GPL-3.0-only`；映像檔的 `/licenses` 內附 GPL 全文、本專案授權
與所有內含套件的授權。`meshtastic` 的版本鎖定於 `uv.lock`，
[THIRD_PARTY_LICENSES](THIRD_PARTY_LICENSES) 附有其原始碼位置。

實際影響：

- 自行架設與使用（個人或組織內部）不產生額外義務，不需要公開任何東西，包含只供
  自己使用的修改。
- 再散布時，無論是否修改，包含重新發佈容器映像檔，都須遵守 GPL-3.0：以 GPL-3.0
  提供對應的原始碼，並保留授權聲明。
- 本專案自行撰寫的檔案本身仍可依 MIT 使用，例如將部分程式碼用在不使用
  `meshtastic` 的軟體中。

以上為摘要說明，並非法律意見；一切以授權條款全文為準。

## 商標

Meshtastic® 是 Meshtastic LLC 的註冊商標。本專案與 Meshtastic LLC 無隸屬或背書
關係。
