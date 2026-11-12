# 錯誤碼

[English](errors.md)

工具遇到預期中的失敗時，會回傳 MCP 工具錯誤，內含固定的錯誤碼、訊息，多數情況
還附上建議的下一步。本文件列出所有錯誤碼，讓 agent 與程式不必解析文字內容也能
判斷該怎麼處理。

## 錯誤的樣子

失敗的呼叫回傳 `isError: true` 的結果，只有一個文字區塊，沒有
`structuredContent`：

```text
Error executing tool node_get_info: gateway_not_found: no gateway with id 'home' Hint: Call gateway_list to see the available gateway ids.
```

文字分為四段：MCP SDK 加上的前綴 `Error executing tool <工具>: `、錯誤碼、訊息，
以及選擇性的 ` Hint: ` 加上建議的下一步。程式可以這樣取出錯誤碼：

```python
import re

match = re.match(r"Error executing tool \S+: ([a-z_]+): ", text)
code = match.group(1) if match else None
```

錯誤碼是固定的：不會改名，意義也不變。訊息與 hint 是寫給人和 agent 看的，措辭
可能調整，請勿比對其內容。之後可能新增錯誤碼，遇到不認得的錯誤碼請當作一般失敗
處理。

有兩種錯誤沒有錯誤碼：

- 參數不符合工具的 input schema（少了 `gateway`、數字欄位傳了字串）時，SDK 在
  工具執行前就拒絕。文字接著是 `N validation error(s) for <工具>Arguments` 與出錯
  的欄位。請修正參數，重試沒有用。
- 服務內部發生非預期的失敗時，前綴後面只有例外訊息。服務端會留下紀錄，請回報給
  管理者。

## 不算錯誤的情況

- 高風險寫入第一次呼叫回傳的是正常結果，`status` 為 `"confirmation_required"`，
  附上預覽與確認碼，此時還沒有任何變更；見
  [確認碼流程](../README.zh-TW.md#確認碼流程)。
- 描述 mesh 狀況的結果把結果放在欄位裡，而不是當成錯誤：traceroute 沒有回應、
  probe 工作項目的 `outcome: "no_response"`、遠端指令一直沒有回覆，這些都是成功
  的呼叫。
- probe 工作（`probe_start`）對某個節點送不出去時，工作會繼續，該項目的 `outcome`
  為 `"not_sent"`，`error_reason` 放下表的錯誤碼，例如 `rate_limited` 或
  `gateway_not_connected`。被取消的項目 `error_reason` 為 `"cancelled"`。

## 錯誤碼一覽

「重試」表示在沒有其他改變的情況下，用相同參數再呼叫一次是否可能成功。

### 參數與查找

| 錯誤碼 | 意義 | 處理方式 | 重試 |
| --- | --- | --- | --- |
| `invalid_argument` | 參數通過 schema，但值不被接受：不認得的設定欄位、超出範圍、節點 id 格式不對、文字超過位元組上限、選項互相衝突。 | 依訊息修正參數。 | 否 |
| `node_not_found` | 閘道節點的 NodeDB 裡沒有符合該 id 或名稱的節點。節點要被閘道聽到之後才會出現。 | 用 `node_list` 搜尋；等節點被聽到。 | 稍後 |
| `node_ambiguous` | 名稱符合多個節點，訊息會列出它們的 id。 | 改用節點 id。 | 否 |
| `channel_not_found` | 該頻道索引沒有在使用。 | `channel_list` 列出頻道。 | 否 |
| `job_not_found` | 沒有該 id 的 probe 工作。 | 不帶 `job_id` 呼叫 `probe_status` 列出最近的工作。 | 否 |
| `chat_not_found` | 沒有該 id 的進行中對話。服務重新啟動後對話即結束。 | `chat_list` 列出進行中的對話；用 `chat_start` 開新的。 | 否 |
| `subscription_not_found` | 這個 token 沒有該 id 的 webhook 訂閱。 | `webhook_status` 列出這個 token 的訂閱。 | 否 |

### 閘道節點與連線

| 錯誤碼 | 意義 | 處理方式 | 重試 |
| --- | --- | --- | --- |
| `gateway_not_found` | 沒有該 id 的閘道節點。 | `gateway_list` 列出 id。 | 否 |
| `gateway_not_connected` | 閘道節點正在連線、等待重連或已停止。訊息會帶狀態與最後一次的連線錯誤。 | 已停止時呼叫 `gateway_start`；否則等自動重連（`gateway_list` 的 `next_retry_at`）。 | 稍後 |
| `gateway_timeout` | 節點沒有及時回應請求，或連線重建期間連線 worker 沒有回應。 | 幾秒後重試；節點可能正在重新開機。 | 是 |
| `gateway_conflict` | `gateway_add` 的 id 或位址已被既有的閘道節點使用。 | 換一個 id；`gateway_list` 列出既有的閘道節點。 | 否 |
| `gateway_not_removable` | 閘道節點定義在設定檔裡，`gateway_remove` 不能刪除。 | 由管理者修改設定檔並重新啟動服務。 | 否 |
| `read_only` | 閘道節點為唯讀：由管理者設定，或韌體太舊、無法判斷版本。寫入與發送都會被拒絕。 | 只使用查詢工具；韌體造成的請升級節點。 | 否 |
| `device_in_use` | 該序列埠屬於已設定的閘道節點。 | 對該閘道節點使用 `node_get_info`。 | 否 |
| `device_unavailable` | 無法開啟序列埠：路徑錯誤、被其他程式占用，或沒有傳進容器。 | 用 `discovery_serial_ports` 檢查路徑。 | 稍後 |

### 寫入閘道節點本身

| 錯誤碼 | 意義 | 處理方式 | 重試 |
| --- | --- | --- | --- |
| `confirmation_invalid` | 確認碼不存在或已經用過。任何不符也會讓確認碼失效。 | 不帶 `confirmation_code` 再呼叫一次，取得新的預覽。 | 否 |
| `confirmation_expired` | 確認碼超過 `safety.confirmation_ttl_seconds`（預設 120）。 | 重新取得預覽。 | 否 |
| `confirmation_mismatch` | 確認碼是發給其他 token、工具、閘道節點、參數或差異的。 | 用真正要套用的參數重新取得預覽。 | 否 |
| `node_rejected` | 節點拒絕 admin 指令，例如 `NOT_AUTHORIZED`（managed mode）或 `BAD_REQUEST`（值對此硬體或韌體無效）。訊息會寫出原因，同一請求中較早的指令已被接受時也會註明。遠端節點也會回報此錯誤。 | 檢查數值與韌體版本；managed mode 需到現場修改節點。 | 否 |
| `no_free_channel` | 八個頻道位置都已使用，或匯入的頻道放不下。 | 刪除不用的次要頻道，或以 `replace` 模式匯入。 | 否 |
| `unsupported` | 硬體做不到所要求的事，例如自行關機。 | 改用 `device_reboot`，或直接斷電。 | 否 |

### 在 mesh 上發送

| 錯誤碼 | 意義 | 處理方式 | 重試 |
| --- | --- | --- | --- |
| `rate_limited` | 閘道節點已用完發送額度（`safety.mesh_rate_limit`）。hint 會寫出要等幾秒。 | 等待該秒數。 | 稍後 |
| `job_running` | 呼叫 `probe_start` 時，該閘道節點已有排隊或執行中的 probe 工作。訊息會寫出該工作，因此也能避免同一工作被重複啟動。 | 用 `probe_status` 追蹤，或用 `probe_cancel` 停止。 | 稍後 |

韌體本身對 traceroute（30 秒）與 telemetry（10 秒）的間隔限制不算錯誤：工具會
等待，並以 `waited_seconds` 回報等了多久。

### 遠端管理

| 錯誤碼 | 意義 | 處理方式 | 重試 |
| --- | --- | --- | --- |
| `remote_admin_unavailable` | 閘道節點無法送出 PKI 加密的 admin 訊息：沒有金鑰對，或 licensed（業餘無線電）模式關閉了加密。 | 參考 `remote_admin_key_info`。 | 否 |
| `remote_key_unknown` | 其中一方沒有對方的公鑰：閘道節點無法為遠端節點加密指令，或遠端節點無法解密（PKI_UNKNOWN_PUBKEY）。 | 等缺少的公鑰從 NodeInfo 學到後再重試：可能是節點自己的廣播，或閘道節點在被這樣拒絕後主動送給節點的那一筆。 | 稍後 |
| `remote_key_mismatch` | 遠端節點收到了指令但解不開（NO_CHANNEL）：它和閘道節點手上的公鑰對不起來，而雙方都不會取代已經存著的對方公鑰。 | 在節點的節點清單移除閘道節點（到現場或用 App），或在閘道節點這邊移除該節點，讓雙方重新學到目前的公鑰。 | 否 |
| `remote_not_trusted` | 遠端節點不接受這個閘道節點的 admin 指令。 | 到現場把閘道節點的公鑰（`remote_admin_key_info`）加入節點的 `security.admin_key`，再呼叫 `remote_node_probe`。 | 否 |
| `remote_unreachable` | 指令沒有送達遠端節點，例如沒有路由或重送次數用完。 | `traceroute` 可看出有沒有路由；稍後重試。 | 稍後 |
| `remote_no_response` | 遠端節點在等待時間內沒有回應查詢。五分鐘內到達的回應仍會記錄，可在 `remote_node_list` 看到。 | 稍後查看 `remote_node_list`，或重試。 | 稍後 |
| `remote_firmware_unsupported` | 遠端節點韌體早於 2.7.15 或版本不明，只能查詢。 | 到現場更新韌體。 | 否 |
| `remote_section_missing` | 遠端節點的回覆裡沒有要求的設定區段，通常是韌體編譯時沒有包含該 module。 | 確認區段名稱；韌體沒有的 module 無法寫入。 | 否 |
| `remote_lockout` | 新的 `security.admin_key` 清單不含這個閘道節點的公鑰，寫入後節點就不再接受它的指令。 | 清單中保留閘道節點的公鑰（`remote_admin_key_info`）。 | 否 |
| `leaves_gateway_radio` | 這個 LoRa 變更會讓節點改用閘道節點沒有使用的無線電設定，之後閘道節點就連不到它。 | 只在整個 mesh 換設定時使用：由遠而近逐一變更，並帶 `leave_gateway_radio: true`。 | 否 |

### Webhook 與對話

| 錯誤碼 | 意義 | 處理方式 | 重試 |
| --- | --- | --- | --- |
| `unauthenticated` | webhook 屬於註冊它的 bearer token，而這個請求沒有 token（例如透過 stdio）。 | 透過 HTTP 並帶 token 連線。 | 否 |
| `webhook_not_registered` | 這個 token 沒有 webhook 端點，無法訂閱或推送對話。 | 先呼叫 `webhook_set`，或對話改用 `auto` 或 `poll` 傳遞。 | 否 |
| `webhook_unreachable` | 無法解析端點主機，或測試用的 `ping` 沒有得到 2xx 回應。端點沒有變更。 | 確認接收端在執行且接受該請求；回應 401 或 403 時，把它的 token 放進 `authorization`。 | 稍後 |
| `webhook_target_refused` | 端點解析到非公開的位址，例如私有、loopback 或 multicast 位址。 | 改用公網可連到的端點。 | 否 |
| `too_many_subscriptions` | 這個 token 的訂閱數已達上限。 | 用 `webhook_unsubscribe` 移除一些。 | 否 |
| `too_many_chats` | 這個 token 進行中的對話數已達上限。 | 用 `chat_stop` 結束一個；`chat_list` 列出它們。 | 否 |
| `chat_ended` | 對話已結束，訊息會寫出原因。 | 用 `chat_start` 開新的對話。 | 否 |
