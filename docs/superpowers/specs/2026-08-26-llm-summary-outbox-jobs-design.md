# LLM 摘要 Outbox 任务登记设计

## 范围

知文发布已在同一数据库事务中写入 `outbox`。本次仅补齐可靠的任务登记链路：

```text
knowpost publish transaction
  -> outbox row
  -> Canal
  -> Kafka canal-outbox
  -> llm-summary consumer
  -> llm_summary_jobs
```

不在本次实现中读取 `content_url` 或调用 LLM。当前帖子表未保存正文；消费者直接请求任意 URL 会引入 SSRF 风险，而仅用标题和标签生成摘要不满足摘要质量要求。

## 幂等性

- `outbox.id` 是源事件的唯一身份，并随 Canal/Kafka 消息传播到 `outbox.Row.ID`。
- `llm_summary_jobs.source_event_id` 是主键。
- 摘要消费者以 `INSERT ... ON DUPLICATE KEY UPDATE` 无变化更新登记任务；Kafka 至少一次交付或消费者崩溃重放都只保留一条任务。
- 消费者只在任务成功持久化后返回成功，因此 Kafka offset 只会在数据库写入完成后提交。

## 后续边界

下一步在确定受控正文来源后，增加任务领取器：领取和结果状态更新在数据库中完成，外部 LLM 调用不放在事务中，并以 `llm-summary:<source_event_id>` 作为提供商幂等键（若提供商支持）。
