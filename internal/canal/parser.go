// Package canal - parseEntries 将 Canal 的 protobuf Entry 解析为业务可读的 JSON 消息。
package canal

import (
	"encoding/json"
	"fmt"
	"strings"

	pbe "github.com/withlin/canal-go/protocol/entry"
	"google.golang.org/protobuf/proto"

	"github.com/zhiguang/app/internal/outbox"
)

// parseEntries 把 Canal row events 转成写入 Kafka 的 JSON 消息。
func parseEntries(entries []*pbe.Entry) ([][]byte, error) {
	payloads := make([][]byte, 0, len(entries))
	for _, entry := range entries {
		if entry.GetEntryType() != pbe.EntryType_ROWDATA {
			continue
		}

		rowChange := new(pbe.RowChange)
		if err := proto.Unmarshal(entry.GetStoreValue(), rowChange); err != nil {
			return nil, fmt.Errorf("parse entries: unmarshal row change: %w", err)
		}

		eventType := rowChange.GetEventType()
		if eventType != pbe.EventType_INSERT && eventType != pbe.EventType_UPDATE {
			continue
		}

		for _, rowData := range rowChange.GetRowDatas() {
			row := outbox.CanalRow{}
			for _, col := range rowData.GetAfterColumns() {
				assignColumn(&row, col)
			}
			envelope := outbox.CanalEnvelope{
				Table: entry.GetHeader().GetTableName(),
				Type:  eventTypeName(eventType),
				Data:  []outbox.CanalRow{row},
			}
			body, err := json.Marshal(envelope)
			if err != nil {
				return nil, fmt.Errorf("parse entries: marshal envelope: %w", err)
			}
			payloads = append(payloads, body)
		}
	}

	return payloads, nil
}

// assignColumn 将 Canal 协议中的 Column 值映射到业务 CanalRow 的对应字段。
func assignColumn(row *outbox.CanalRow, col *pbe.Column) {
	switch strings.ToLower(col.GetName()) {
	case "id":
		row.ID = col.GetValue()
	case "aggregate_type":
		row.AggregateType = col.GetValue()
	case "aggregate_id":
		row.AggregateID = col.GetValue()
	case "type":
		row.Type = col.GetValue()
	case "payload":
		row.Payload = col.GetValue()
	}
}

// eventTypeName 将 protobuf 中的事件类型枚举转为字符串表示。
//
// 功能：
//
//	将 Canal 协议中的 EventType 枚举（INSERT/UPDATE/DELETE 等）
//	映射为 Go 字符串，用于 JSON 序列化中的 "type" 字段。
//
// 参数：
//   - eventType: protobuf 枚举值（pbe.EventType）
//
// 返回值：
//   - string: "INSERT"、"UPDATE" 或空字符串（非 INSERT/UPDATE 类型）
//
// 设计决策：
//
//	只处理 INSERT 和 UPDATE 而不处理 DELETE，是因为 parseEntries
//	入口已过滤了 DELETE 事件，因此此处永远不需要返回 "DELETE"。
//	但 default 分支返回空字符串以防万一下游调用扩展了 eventType 处理。
const (
	canalEventInsert = "INSERT"
	canalEventUpdate = "UPDATE"
	canalEventDelete = "DELETE"
)

func eventTypeName(eventType pbe.EventType) string {
	switch eventType {
	case pbe.EventType_INSERT:
		return canalEventInsert
	case pbe.EventType_UPDATE:
		return canalEventUpdate
	default:
		return ""
	}
}
