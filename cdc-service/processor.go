package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
)

type relationMap map[uint32]*pglogrepl.RelationMessage

func processReplicationMessages(ctx context.Context, db *pgx.Conn) error {
	clientXLogPos := pglogrepl.LSN(0)
	standbyMessageTimeout := 10 * time.Second
	nextStandbyMessageDeadline := time.Now().Add(standbyMessageTimeout)
	relations := make(relationMap)

	for {
		if time.Now().After(nextStandbyMessageDeadline) {
			err := pglogrepl.SendStandbyStatusUpdate(ctx, db.PgConn(), pglogrepl.StandbyStatusUpdate{
				WALWritePosition: clientXLogPos,
			})
			if err != nil {
				return fmt.Errorf("failed to send standby status: %w", err)
			}
			nextStandbyMessageDeadline = time.Now().Add(standbyMessageTimeout)
		}

		ctxWithTimeout, cancel := context.WithDeadline(ctx, nextStandbyMessageDeadline)
		rawMsg, err := db.PgConn().ReceiveMessage(ctxWithTimeout)
		cancel()

		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				continue
			}
			return fmt.Errorf("failed to receive message: %w", err)
		}

		if err := handleMessage(rawMsg, ctx, relations, &clientXLogPos, &nextStandbyMessageDeadline); err != nil {
			log.Printf("Error handling message: %v", err)
		}
	}
}

func handleMessage(rawMsg interface{}, ctx context.Context, relations relationMap, clientXLogPos *pglogrepl.LSN, nextDeadline *time.Time) error {
	msg, ok := rawMsg.(*pgproto3.CopyData)
	if !ok {
		return nil
	}

	switch msg.Data[0] {
	case pglogrepl.PrimaryKeepaliveMessageByteID:
		return handleKeepalive(msg, clientXLogPos, nextDeadline)

	case pglogrepl.XLogDataByteID:
		return handleXLogData(msg, ctx, relations, clientXLogPos)
	}

	return nil
}

func handleKeepalive(msg *pgproto3.CopyData, clientXLogPos *pglogrepl.LSN, nextDeadline *time.Time) error {
	pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(msg.Data[1:])
	if err != nil {
		return fmt.Errorf("failed to parse keepalive: %w", err)
	}

	if pkm.ReplyRequested {
		*nextDeadline = time.Time{}
	}
	*clientXLogPos = pkm.ServerWALEnd
	return nil
}

func handleXLogData(msg *pgproto3.CopyData, ctx context.Context, relations relationMap, clientXLogPos *pglogrepl.LSN) error {
	xld, err := pglogrepl.ParseXLogData(msg.Data[1:])
	if err != nil {
		return fmt.Errorf("failed to parse XLogData: %w", err)
	}

	logicalMsg, err := pglogrepl.Parse(xld.WALData)
	if err != nil {
		return fmt.Errorf("failed to parse logical message: %w", err)
	}

	switch logicalMsg := logicalMsg.(type) {
	case *pglogrepl.RelationMessage:
		relations[logicalMsg.RelationID] = logicalMsg

	case *pglogrepl.InsertMessage:
		rel, ok := relations[logicalMsg.RelationID]
		if !ok {
			log.Printf("Unknown relation ID %d", logicalMsg.RelationID)
			return nil
		}

		if rel.RelationName == tableName {
			if err := handleInsert(ctx, logicalMsg, rel, xld.WALStart); err != nil {
				return err
			}
			*clientXLogPos = xld.WALStart + pglogrepl.LSN(len(xld.WALData))
		}

	case *pglogrepl.BeginMessage:
		*clientXLogPos = xld.WALStart

	case *pglogrepl.CommitMessage:
		*clientXLogPos = xld.WALStart + pglogrepl.LSN(len(xld.WALData))
	}

	return nil
}

func handleInsert(ctx context.Context, msg *pglogrepl.InsertMessage, rel *pglogrepl.RelationMessage, lsn pglogrepl.LSN) error {
	event, err := parseInsertTuple(msg.Tuple, rel)
	if err != nil {
		return fmt.Errorf("failed to parse insert tuple: %w", err)
	}

	log.Printf("Processing outbox event ID: %d, OrderID: %d", event.ID, event.OrderID)

	if err := processEvent(ctx, event); err != nil {
		return fmt.Errorf("failed to process event: %w", err)
	}

	log.Printf("Successfully published outbox event ID: %d to Kafka", event.ID)
	return nil
}

func parseInsertTuple(tuple *pglogrepl.TupleData, rel *pglogrepl.RelationMessage) (*OutboxEvent, error) {
	event := &OutboxEvent{}

	for idx, col := range tuple.Columns {
		if col.Data == nil {
			continue
		}

		colName := rel.Columns[idx].Name
		colValue := string(col.Data)

		switch colName {
		case "id":
			var id int64
			if _, err := fmt.Sscanf(colValue, "%d", &id); err != nil {
				return nil, fmt.Errorf("failed to parse id: %w", err)
			}
			event.ID = id

		case "order_id":
			var orderID int64
			if _, err := fmt.Sscanf(colValue, "%d", &orderID); err != nil {
				return nil, fmt.Errorf("failed to parse order_id: %w", err)
			}
			event.OrderID = orderID

		case "payload":
			event.Payload = json.RawMessage(col.Data)

		case "created_at":
			createdAt, err := time.Parse("2006-01-02 15:04:05", colValue)
			if err != nil {
				createdAt, err = time.Parse(time.RFC3339, colValue)
				if err != nil {
					return nil, fmt.Errorf("failed to parse created_at: %w", err)
				}
			}
			event.CreatedAt = createdAt
		}
	}

	return event, nil
}
