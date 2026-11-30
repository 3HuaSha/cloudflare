# 香港 MQTT 收数 Worker 部署

香港 ESP32 继续往 MyQttHub 的 `viva/testing` 发布。Cloudflare Worker 每分钟用 HTTPS 拉取消息，通过 Hyperdrive 写入 PostgreSQL，然后凭数据库中保存的进度确认收件。MachineMeter API 继续通过 `pg` 读它自己的 PostgreSQL 查询。

## 1. 准备 MyQttHub

在 MyQttHub 创建独立的收数 Client ID，例如 `hk_cloudflare_reader`。授权它订阅 `viva/testing`，并准备该客户端的用户名和密码。板子继续使用各自原有的 Client ID。

## 2. 准备 PostgreSQL 和 Hyperdrive

1. 在要接收数据的 PostgreSQL 数据库中打开并执行 `sql/001_hk_mqtt.sql`。可以用 pgAdmin 的 Query Tool。脚本建出 `hk_mqtt` schema 和三张表。
2. 在 Cloudflare 的 **Hyperdrive** 创建配置，连接同一个 PostgreSQL 数据库，关闭查询缓存。给 Hyperdrive 使用的 PostgreSQL 角色授予 `hk_mqtt` 的 `USAGE`，以及这三张表的 `SELECT`、`INSERT`、`UPDATE` 权限。如果用同一个角色执行建表和收数，它已经拥有这些表。
3. 编辑 `wrangler.jsonc`，把全零的 Hyperdrive ID 换成控制台里生成的 ID，把 `MQTT_CLIENT_ID` 改成实际登记的客户端 ID。香港固件默认用 `node02.myqtthub.com` 和 `viva/testing`。如果现场改过 broker 或主题，把对应值也改掉。`MQTT_HTTP_ORIGIN` 填该 broker 的 **HTTPS** 地址。

[Hyperdrive 设置文档](https://developers.cloudflare.com/hyperdrive/get-started/)

如果建表账号与 Hyperdrive 账号分开，可以用下面的授权命令。把 `hk_ingest_writer` 换成你的 Hyperdrive 角色名：

```sql
GRANT USAGE ON SCHEMA hk_mqtt TO hk_ingest_writer;
GRANT SELECT, INSERT, UPDATE ON
    hk_mqtt.consumer_state, hk_mqtt.latest, hk_mqtt.test_receipts
TO hk_ingest_writer;
```

## 3. 部署 Worker

安装带 npm 的 Node.js 22.12 或更新版本。在解压后的项目目录打开 PowerShell，依次运行：

```powershell
npm ci
npx wrangler login
npm run check
npx wrangler secret put MQTT_USERNAME
npx wrangler secret put MQTT_PASSWORD
npm run deploy
npm run tail
```

执行 `secret put` 时按终端提示输入 MyQttHub 收数账号的凭据。如果 Wrangler 询问是否为首次设置密钥创建 Worker，选择确认。`npm run check` 做本地打包检查，`npm run deploy` 发布完成版。配置里的 Cron 已设为 `* * * * *`。

## 4. 用香港网页验证

1. 等 Worker 日志出现 `hk_mqtt_session_saved`，表示已登录 MyQttHub 并完成订阅。
2. 在香港测试网页按「发送 MQTT 测试消息」，记下显示的 `test_id`，等下一轮执行。
3. 在 PostgreSQL 运行以下查询，对照网页的 `test_id`：

```sql
SELECT client_id, test_id, ingested_at
FROM hk_mqtt.test_receipts
ORDER BY ingested_at DESC
LIMIT 10;
```

接上机台开始读取后，可以用以下查询核对真实读数：

```sql
SELECT machine, client_id, ingested_at,
       payload->>'read_status' AS read_status, payload->>'A73' AS a73
FROM hk_mqtt.latest
ORDER BY ingested_at DESC;
```

`latest` 保留每个 Client ID 的最新一份 JSON。`ingested_at` 是数据库入库时间。MyQttHub 的 HTTPS 会话有有效期，Worker 会重新登录；会话更换时，broker 可能丢弃旧会话尚未拉取的消息。日志中的 `dropped` 或 `replacedDiscarded` 大于 0 时，可用它确认 broker 报告了丢弃。

## 5. 接原 MachineMeter API

这个包完成收数入库。旧 API 查询的 `"MachineMeter"."BoardStatus"` 和 `"MachineMeter"."Meter"` 需要等实际报文验证后，再从 `hk_mqtt.latest` 做字段映射。第一版继续把工单剩余量留空。固件的 `running` 和 `read_status` 描述 ESP32 的读数状态，不能据此判断注塑机正在生产。

[MyQttHub HTTPS 登录、订阅及拉取](https://support.asplhosting.com/t/rest-api-to-manage-myqtthub-service/86)
