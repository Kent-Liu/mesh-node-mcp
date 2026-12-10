# 部署指南

[English](deployment.md)

本文件補充 [README](../README.zh-TW.md) 快速上手沒有涵蓋的部分：連線方式的選擇、
各平台的 USB 序列埠、對外開放服務，以及疑難排解。

## TCP 或 USB 序列埠

建議使用 TCP（Wi-Fi 或乙太網路，port 4403）。各平台做法相同，不需要裝置
passthrough。

節點同一時間只服務一個 TCP client；有新的 client 連入時，節點會關閉既有連線。
因此以 Wi-Fi 連線的手機 App、使用 `--host` 的 `meshtastic` CLI，或另一份本服務，
都會與本服務互相中斷。閘道節點的 TCP API 請只給本服務使用；手機仍可改用藍牙，
USB 序列埠也不受影響。

開啟 Wi-Fi 省電的節點，剛喚醒時偶爾會漏掉第一個請求。服務會自動重送一次，通常
只會感覺回應稍慢。

沒有 Wi-Fi 的節點（例如 nRF52 板子）適合使用 USB 序列埠。請使用穩定的
`/dev/serial/by-id/...` 路徑，不要用 `/dev/ttyUSB0` 或 `/dev/ttyACM0`，後者的編號
在重新插拔或重開機後可能改變。

## 各平台

### Linux

Docker Engine 可同時使用 TCP 與 USB 序列埠。

固定的 USB 裝置：取消 [compose/compose.yaml](../compose/compose.yaml) 中 `devices`
的註解，並在 `config.yaml` 使用相同路徑：

```yaml
    devices:
      - /dev/serial/by-id/usb-Silicon_Labs_CP2102_USB_to_UART_Bridge_Controller_0001-if00-port0
```

容器內的執行帳號屬於 `dialout` 群組（GID 20）。若 host 上該裝置屬於其他群組，
加入其數字 GID：

```sh
stat -c '%g' /dev/serial/by-id/usb-...   # 顯示群組 ID
```

```yaml
    group_add:
      - "986"
```

若要讓 `discovery_serial_ports` 看得到容器啟動後才插上的裝置，再加上覆寫檔；它會
掛載 `/dev`，但只允許存取 USB 序列埠裝置：

```sh
docker compose -f compose/compose.yaml -f compose/compose.serial-detect.yaml --env-file .env up -d
```

### macOS

Docker Desktop 無法把 USB 裝置傳進容器，請使用 TCP；或改用
[OrbStack](https://docs.orbstack.dev/features/usb)，它可將 USB 序列埠轉接到其
Linux 環境。使用 OrbStack 時先 attach 裝置（`orb usb list`、`orb usb attach <id>`），
再比照 Linux 以 `devices` 傳入容器。

較新的 macOS 上，即使 Mac 本身連得到區網節點，容器連線時仍可能出現 connection
refused 或逾時。請到「系統設定 → 隱私權與安全性 → 區域網路」允許 Docker，然後
重新啟動 Docker。

### Windows

Docker Desktop 請使用 TCP。USB 序列埠需以
[usbipd-win](https://github.com/dorssel/usbipd-win) 將裝置 attach 到 WSL 2，並在該
WSL 發行版內執行 Docker Engine，之後比照 Linux 設定。

## 對外開放服務

服務以一般 HTTP 在 8080 port 提供，每個請求都以 Bearer token 驗證。

- 請放在可信任的網路。需要從外部存取時，使用 Tailscale 等 VPN 或處理 TLS 的反向
  代理；不要從網際網路轉發 8080 port。
- 只想監聽特定位址時修改 port 對應，例如反向代理在同一台主機時使用
  `"127.0.0.1:8080:8080"`。
- 每個 Agent 或使用者各給一組 token，稽核紀錄才分得出是誰操作：

  ```yaml
  auth:
    tokens:
      - name: desktop-agent
        value_env: MESH_NODE_MCP_TOKEN
      - name: automation
        value_env: MESH_NODE_MCP_TOKEN_AUTOMATION
  ```

  每個環境變數都要加到 `.env` 與 compose 檔的 `environment`。要撤銷 token 時，
  刪除該項目並重新啟動容器。

## 限制 Agent 的權限

| 設定 | 效果 |
|---|---|
| `safety.read_only: true` | 只註冊查詢類工具 |
| `gateways[].read_only: true` | 拒絕對該閘道節點的寫入 |
| `safety.disabled_tools` | 列出的工具不註冊 |
| `safety.mesh_rate_limit` | 限制每個閘道節點的訊息、telemetry 請求與 traceroute 次數 |
| `safety.expose_channel_keys` | 註冊會回傳 channel 金鑰的 `channel_url_export`；非必要請保持關閉 |
| `safety.confirmation_ttl_seconds` | 高風險操作確認碼的有效秒數 |

修改後請執行 `check-config`；`disabled_tools` 中不存在的工具名稱會回報為錯誤。

每個工具的 schema 都會隨每次請求送給 agent 的模型，其中寫入與高風險工具佔了
大部分篇幅。若部署只需要監看 mesh，把它們列入 `disabled_tools`，既讓 agent 看不到
這些工具，也讓模型每次請求要讀的內容少掉一大截。

## 與其他 client 共用節點

節點同一時間只服務一個 TCP client：手機 App 與本服務會互相把連線搶走。
`gateway_stop` 會關閉連線並維持關閉，節點在呼叫 `gateway_start` 之前都是空的。
因為不變更任何設定，設定檔中宣告的閘道節點同樣適用；停止狀態在服務重啟後仍然保留。

`gateways[].restart` 決定非預期斷線後的行為：

| 值 | 行為 |
|---|---|
| `unless-stopped`（預設） | 以指數退避重連；`gateway_stop` 之後維持停止 |
| `no` | 只在服務啟動時連線一次；任何斷線後維持停止，直到 `gateway_start` |

平常以手機使用、只偶爾交給 Agent 的節點適合設為 `no`。`gateway_list` 會回報
`stopped_since` 與 `stopped_reason`，可用來區分訊息紀錄的空白是服務沒連線，還是
節點本身安靜。

## 遠端管理節點

`remote_*` 工具管理閘道節點透過 LoRa 連到的節點。遠端節點只在閘道節點的公鑰列於
自己的 `security.admin_key` 時才接受這些指令，而加入公鑰必須在現場或以直連完成：

1. 呼叫 `remote_admin_key_info` 取得閘道節點的公鑰。
2. 直連遠端節點並加入公鑰，可用官方 CLI（`meshtastic --set security.admin_key base64:<key>`）
   或 App 的安全性設定。一顆節點最多可放三把 admin key。
3. 呼叫 `remote_node_probe`。`trusted` 表示節點接受閘道節點；結果也會列出韌體
   版本，寫入需要 2.7.15 以上。

兩顆節點都要先收過對方的 NodeInfo：閘道節點以遠端節點的公鑰加密，遠端節點則需要
閘道節點的公鑰才能解密。缺少公鑰的遠端節點會直接丟棄封包、不回任何訊息，結果會是
`no_response`。

每個請求都要經 mesh 往返。多跳時回覆常要 30 秒以上，因此工具對每個請求最多等待
`remote_admin.reply_timeout_seconds`（預設 90 秒）。MCP client 的工具逾時請設得比
這個時間再加上下面的指令等待時間更長。服務只對寫入前的讀取重送一次，其餘由韌體自行
重傳；逾時後五分鐘內到達的回覆，仍會記錄在 `remote_node_list` 與影子清單。

遠端節點成功執行指令（例如變更最愛）後不會回覆，韌體只回覆拒絕。因此
`remote_node_set_favorite`、`remote_node_remove`、`remote_node_add`、`remote_node_set_time` 等待 `remote_admin.command_wait_seconds`（預設 30 秒）
看有沒有被拒絕，之後回報指令已送出，`remote_acknowledged` 為 false，最愛的影子清單項目為
`unconfirmed`，這是正常結果。遠端節點就在閘道節點旁邊時，因為沒有節點確認收到封包，
閘道節點也可能回報 `MAX_RETRANSMIT`，但指令可能已經執行，結果中會註明。因為要先取得
session passkey，一個指令可能需要兩個請求。

遠端設定的寫入（`remote_config_set`，以及 owner、固定座標、channel、金鑰、重新開機
等工具）會先讀取目前值，因為韌體每次寫入都以整個區段取代，寫入後再讀回確認。所以
一次呼叫可能包含讀取、passkey 請求、指令等待與讀回。寫入前的讀取沒有回覆時會重送
一次，因為多跳時封包遺失很常見，所以預設值下一次呼叫最長約 390 秒，MCP client 的
工具逾時請設得比這更長。會讓節點重新開機的變更在送出指令後就回傳，之後由背景
讀回工作確認，可用 `probe_status` 查看。`remote_channel_list` 每個 channel 各要一個
請求，讀到第一個未使用的位置為止，中間會等速率限制，所以花的時間更長。
`remote_channel_add` 會沿用 10 分鐘內讀過的 channel 清單，只重讀要寫入的那一格，
所以建議先列出 channel 再新增。`remote_channel_delete` 與 Meshtastic app 一樣把後面
的 channel 往前移一格，每移動一個 channel 就多一次寫入與讀回。

無法經 mesh 補救的遠端變更一律拒絕：admin key 清單不含閘道節點的公鑰、忽略閘道
節點、刪除 primary channel、透過 `remote_config_set` 設定金鑰。會讓節點離開閘道節點
所在無線電頻道的 LoRa 設定，除非呼叫時帶 `leave_gateway_radio: true`，否則也會拒絕；
整個 mesh 換設定時，由最遠的節點開始，閘道節點最後換。

- 遠端節點接受閘道節點的金鑰後，韌體會在該節點上把閘道節點設為最愛（角色為
  `CLIENT_BASE` 時除外）。
- 無法向遠端節點讀取最愛清單。`remote_favorite_list` 顯示的是影子清單：該節點曾直連
  本服務時自身 NodeDB 的內容，加上透過 `remote_node_set_favorite`、
  `remote_node_remove`、`remote_node_add` 所做的變更。在手機 App 上做的變更不會反映。
- 變更閘道節點的金鑰對後，所有存著舊公鑰的節點都不再接受遠端管理，
  `remote_node_list` 也會針對新金鑰重新開始。
- 若不想讓 Agent 做遠端管理，把二十二個 `remote_*` 工具列入 `safety.disabled_tools`。

## 長期觀察節點

查詢類工具只回報節點目前的狀態。`watch_add` 把節點加入某個閘道節點的監看名單，
之後它送來的資料都會被保存，`watch_history` 便能呈現例如電量在數週內的變化。樣本
保留 `storage.watch_retention_days` 天（預設 90）。

一顆監看節點若每 15 分鐘報一次位置、每 30 分鐘報一次 telemetry，大約每天 150 列，
90 天約數 MB；每分鐘都有封包的節點 90 天則接近 30 MB。名單只放真正要追蹤的節點，
這才是有效的槓桿；調短保留天數能限制檔案大小，但不會減少寫入量。

閘道節點自身是其中最耗的一項。實測它的 device telemetry 每分鐘送達 client 一次，
約每天 1600 列，等於只做週期性廣播的鄰居節點的十倍左右。這個間隔取決於節點自身的
telemetry 設定，請實測而不要假設。要記錄閘道節點的趨勢時再監看，不建議預設放進
名單。

列數會低估實際落到磁碟的量。每筆樣本各自 commit，而 SQLite 會為資料表與它的每個
索引寫入完整的頁面，因此一列 200 位元組的資料要付出數十 KB 的寫入，一顆每分鐘一
筆的節點每天累計為數十 MB。這對磁碟空間無關緊要，但在以 SD 卡開機的裝置上值得
知道。

## 訊息通知

client 不必反覆呼叫 `message_list`，可以用 `webhook_set` 註冊 webhook 端點，再以
`webhook_subscribe` 訂閱某個 channel，或閘道節點收到的私訊。每則符合的訊息收到後
都會連同內容送到端點；透過本服務送出的訊息不會通知。每個 token 只有一個端點，也只
看得到自己的訂閱；同一個 channel 可以由多個 token 各自訂閱。

- URL 必須是 https，主機名稱解析出的位址也必須全部是公開位址：私有網段、
  loopback、link-local，以及 Tailscale 使用的 CGNAT 網段都會被拒絕，也不跟隨
  redirect。`webhooks.allow_private_targets` 可在本機開發時放寬位址檢查，但 https
  仍是必要條件，接收端的憑證必須是容器信任的。
- `webhook_set` 會先送出 `ping` 事件，端點沒有回應 2xx 就不會儲存任何設定。
- 有些接收端不看簽章、只認 token，例如自動化服務的 webhook 觸發器，這時 `ping` 會
  得到 401 或 403。請把完整的 header 值（例如 `Bearer <token>`）以 `authorization`
  傳給 `webhook_set`；之後每個請求都會帶上 `Authorization` header，這個值與金鑰一樣
  存在資料庫，任何工具都不會回傳。
- 每個請求都帶有 `X-Mesh-Node-Event`、`X-Mesh-Node-Delivery`（重試時不變，可用來
  去重）與 `X-Mesh-Node-Signature: t=<unix 秒>,v1=<hex>`，`v1` 是以金鑰對
  `<t>.<原始本文>` 計算的 HMAC-SHA256。請在解析 JSON 之前以原始本文驗證，並拒絕
  過舊的時間戳記：

  ```python
  import hashlib
  import hmac
  import time


  def verify(secret: str, header: str, body: bytes, tolerance: int = 300) -> bool:
      fields = dict(part.split("=", 1) for part in header.split(","))
      timestamp = int(fields["t"])
      expected = hmac.new(
          secret.encode(), f"{timestamp}.".encode() + body, hashlib.sha256
      ).hexdigest()
      fresh = abs(time.time() - timestamp) <= tolerance
      return fresh and hmac.compare_digest(expected, fields["v1"])
  ```

- 每則通知在大約六分鐘內最多嘗試四次，只有連線錯誤、逾時、429 與 5xx 才會重試。
  通知的到達順序不保證，請依訊息 `id` 排序。最終放棄的通知會列在
  `webhook_failures`，保留 `storage.webhook_failure_retention_days` 天（預設 7）；
  服務重啟時，尚未送出的通知會遺失。每則通知都帶有訊息 id，client 可以用
  `message_list` 補取漏掉的訊息。
- 派送失敗的端點不會被停用，`webhook_status` 會標示最後一次的錯誤與連續失敗次數。
- 從設定檔移除某個 token 後，該 token 的端點就不再收到通知。

## 對話模式

`chat_start` 開啟與某個 channel 的對話，或以私訊與某個節點對話。之後 Agent 以
`chat_send` 轉送使用者的文字（超過 150 bytes 時自動切成最多五則，每則開頭加上 `(1/3) ` 這類編號，讓收訊方看得出是否漏收），並把對方的回覆
呈現給使用者。切開的各則會等前一則確認有鄰居轉發或對方 ACK（最多等 10 秒），且距前一則至少 8 秒才送出：
LoRa 無法邊發邊收，緊接著送出的下一則，容易在鄰居轉發前一則、或鄰居自己接著發話（例如 bot 回覆前一則）時於空中遺失。
多跳時 ACK 可能要數十秒才回來，送出後 5 分鐘內到達的 ACK 仍會更新 `message_list` 中該則訊息的送達狀態。對話以 `chat_stop` 結束；雙向都沒有訊息達 30 分鐘，或服務重啟時，
也會自動結束。

回覆送到 Agent 的方式有兩種：

- 沒有 webhook 端點時，Agent 呼叫 `chat_wait`：有訊息或送出的訊息送達失敗就立即
  回傳，否則等到 `timeout_seconds`（預設 60 秒，上限 300 秒）。成功的送達狀態不會
  讓等待提前結束，會在下一次回傳時一併帶回。MCP client 自己的工具呼叫逾時必須比
  這個值長。每次呼叫都是 Agent 模型的一輪推論，等待越久越省 token，但等待期間使用者
  輸入的文字要等呼叫返回後才會送出。
- token 已註冊端點時，回覆改為送到端點，`chat_ids` 中帶有對話 id，Agent 不需要輪詢。
  服務只負責把請求送到，要讓 Agent 因此開始新的一輪，由 client 端處理。端點沒有收下
  的回覆，仍會在下一次 `chat_send` 或 `chat_wait` 時取回。

## 資料與備份

`mesh-node-mcp-data` volume 存放 SQLite 資料庫：收到與送出的訊息（保留
`storage.message_retention_days` 天）、監看節點的樣本（保留
`storage.watch_retention_days` 天）、各節點依路徑統計的收包次數（`storage.arrival_retention_days`
天，預設 7）、每次 traceroute 與 telemetry 請求及其結果（`storage.probe_retention_days`
天，預設 90）、稽核紀錄、以 `gateway_add` 新增的閘道節點、
webhook 端點與其簽章金鑰，以及以 `config_backup` 建立的節點備份。節點備份含有節點的秘密（私鑰、Wi-Fi 密碼、
channel 與 MQTT 金鑰），這個 volume 及其任何複本都要當成機密資料保管，不再需要的
備份請以 `config_backup_delete` 刪除。請在服務停止時備份 volume：

```sh
docker compose -f compose/compose.yaml --env-file .env stop
docker run --rm -v mesh-node-mcp_mesh-node-mcp-data:/data -v "$PWD":/backup \
  busybox tar czf /backup/mesh-node-mcp-data.tgz -C /data .
docker compose -f compose/compose.yaml --env-file .env start
```

更新韌體或進行較大的變更前，先用 `config_backup` 備份節點。韌體更新重置設定或金鑰
後，`config_restore` 會列出差異並寫回；可用 `parts` 限定範圍，例如只還原金鑰對時指定
`config.security`。

## 健康檢查與日誌

容器的 health check 只反映服務本身是否正常。閘道節點斷線不會讓容器變成
unhealthy，因此節點離線不會導致容器反覆重啟；連線狀態請看 `gateway_list` 或日誌。
搭配日誌收集工具時可設定 `logging.format: json`，排查問題時可設定
`logging.level: DEBUG`。

## 疑難排解

| 狀況 | 可能原因 |
|---|---|
| 閘道節點一直是 `connecting` 或 `disconnected`，但 host 連得到節點 | macOS 區域網路權限（見上文），或容器網路與節點之間有防火牆 |
| 閘道節點每隔幾秒或幾分鐘就重新連線 | 有其他 TCP client（手機 App、CLI、另一份服務）在使用同一顆節點；需要時可用 `gateway_stop` 把節點讓出去 |
| 閘道節點一直是 `stopped` | 有人呼叫過 `gateway_stop`，或斷線後 `restart` 設為 `no`；以 `gateway_start` 重新連線 |
| `watch_history` 查不到資料 | 節點是在查詢期間之後才加入名單，或根本不在名單上；加入前的資料不會回溯保存 |
| `webhook_set` 回傳 `webhook_target_refused` | 主機解析到私有、loopback、link-local 或 CGNAT（Tailscale）位址；端點必須能從公開網路連到 |
| `webhook_set` 回傳 `webhook_unreachable` | 端點沒有以 2xx 回應 `ping`：接收端沒有執行、簽章驗證不通過，或憑證不被信任 |
| `webhook_set` 回傳 `webhook_unreachable`，狀態為 HTTP 401 或 403 | 接收端要求 token；請以 `authorization` 傳入，例如 `Bearer <token>` |
| 收不到通知了 | `webhook_status` 會顯示最後一次的錯誤；`webhook_failures` 列出漏掉的通知與訊息 id，可用 `message_list` 補取 |
| `chat_wait` 因 client 逾時而失敗 | client 的工具呼叫逾時比 `timeout_seconds` 短 |
| 開啟序列埠出現 `Permission denied` | 裝置群組不是 `dialout`；以 `group_add` 加入其 GID |
| 探測時板子重新開機 | 部分 USB 橋接晶片在開啟序列埠時觸發 DTR/RTS；只探測確定要用的序列埠 |
| `discovery_serial_ports` 沒有任何結果 | 裝置沒有傳進容器；使用 `devices` 或 serial-detect 覆寫檔（Linux） |
| 寫入回傳 `read_only` | 韌體低於 2.7.15、無法判定韌體版本，或設定檔設為唯讀；`gateway_list` 會列出原因 |
| `confirmation_mismatch` | 參數改變，或預覽後節點目前值已被改變；不帶確認碼重新呼叫以取得新的預覽 |

## 映像檔內的授權檔案

映像檔內含 `/licenses/LICENSE`（本專案的 MIT 授權）、`/licenses/GPL-3.0.txt`、
`/licenses/THIRD_PARTY_LICENSES`，以及 `/licenses/packages` 下各套件的授權全文。
`meshtastic` 版本鎖定於 `uv.lock`，`THIRD_PARTY_LICENSES` 附有對應版本的原始碼
tag 連結。重新散布時的義務請見 README 的授權章節。
