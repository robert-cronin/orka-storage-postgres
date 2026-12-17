package pgstore

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
)

// initialMessageBatchCapacity sizes a batch slice for a typical inbox read.
const initialMessageBatchCapacity = 32

// sentMessage is the identity SendMessage assigns. The operation receipt
// keeps only this, not the message's content, so the content leaves the
// store with the message when Task cleanup deletes it.
type sentMessage struct {
	ID        int64
	CreatedAt time.Time
}

// SendMessage implements storagev1.MessageStore. It writes the assigned ID
// and creation time back into msg once the message has committed. A caller's
// creation time is kept; a zero one gets the database clock.
func (s *Store) SendMessage(ctx context.Context, msg *storagev1.Message) error {
	if msg == nil {
		return storagev1.ValidationErrorf("message is required")
	}
	request := *msg
	sent, err := writeOperation(ctx, s, "SendMessage", nil,
		func(ctx context.Context, tx pgx.Tx, now time.Time) (sentMessage, error) {
			if len(request.Content) > storagev1.MaxMessageContentBytes {
				return sentMessage{}, storagev1.TooLargeError{
					What: "message content", Size: int64(len(request.Content)), Limit: storagev1.MaxMessageContentBytes,
				}
			}
			for _, field := range []struct{ name, value string }{
				{"namespace", request.Namespace}, {"fromTask", request.FromTask},
				{"toTask", request.ToTask}, {"parentTask", request.ParentTask},
			} {
				if len(field.value) > storagev1.MaxControlIdentifierBytes {
					return sentMessage{}, storagev1.ValidationErrorf("message %s exceeds %d bytes",
						field.name, storagev1.MaxControlIdentifierBytes)
				}
			}
			if err := checkContextFence(ctx, tx, lockGuards); err != nil {
				return sentMessage{}, err
			}
			createdAt := request.CreatedAt.UTC()
			if createdAt.IsZero() {
				createdAt = now
			}
			stored, err := encodeTime(createdAt)
			if err != nil {
				return sentMessage{}, err
			}
			// The ID is taken last, in the statement that inserts the message,
			// so the counter row is held only from there to the commit.
			sent := sentMessage{CreatedAt: createdAt}
			if err := tx.QueryRow(ctx, `WITH assigned AS (UPDATE message_ids SET last_id = last_id + 1 RETURNING last_id)
				INSERT INTO messages (id, namespace, from_task, to_task, parent_task, content, created_at)
				SELECT assigned.last_id, $1, $2, $3, $4, $5, $6 FROM assigned
				RETURNING id`,
				request.Namespace, request.FromTask, request.ToTask, request.ParentTask, request.Content, stored,
			).Scan(&sent.ID); err != nil {
				return sentMessage{}, fmt.Errorf("send the message: %w", err)
			}
			return sent, nil
		})
	if err != nil {
		return err
	}
	msg.ID, msg.CreatedAt = sent.ID, sent.CreatedAt
	return nil
}

// ListUnreadMessages implements storagev1.MessageStore: up to limit of the
// oldest unread messages in a Task's inbox, without marking them.
func (s *Store) ListUnreadMessages(
	ctx context.Context, namespace, taskName, parentTask string, limit int,
) ([]storagev1.Message, error) {
	limit, err := storagev1.MessageBatchLimit(limit)
	if err != nil {
		return nil, err
	}
	var messages []storagev1.Message
	err = s.read(ctx, "ListUnreadMessages", func(ctx context.Context, tx pgx.Tx) error {
		if err := checkContextFence(ctx, tx, readGuards); err != nil {
			return err
		}
		var err error
		messages, err = selectUnreadMessages(ctx, tx, namespace, taskName, parentTask, limit)
		return err
	})
	if err != nil {
		return nil, err
	}
	return messages, nil
}

// ConsumeMessages implements storagev1.MessageStore: up to request.Limit of
// the oldest unread messages in a Task's inbox, marked read by ID. The
// operation receipt keeps only the IDs; a replay reads those messages again
// after the Task data fence check, so it leaves out a message deleted since.
func (s *Store) ConsumeMessages(ctx context.Context, request storagev1.ConsumeMessagesRequest) ([]storagev1.Message, error) {
	limit, err := storagev1.MessageBatchLimit(request.Limit)
	if err != nil {
		return nil, err
	}
	var messages []storagev1.Message
	_, err = writeOperationRereading(ctx, s, "ConsumeMessages", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) ([]int64, error) {
			messages = nil
			if err := checkContextFence(ctx, tx, lockGuards); err != nil {
				return nil, err
			}
			selected, err := selectUnreadMessages(ctx, tx, request.Namespace, request.TaskName, request.ParentTask, limit)
			if err != nil {
				return nil, err
			}
			ids := messageIDs(selected)
			if len(ids) > 0 {
				// Mark exactly the selected messages, by ID, so a message the
				// selection did not return is never marked.
				if _, err := tx.Exec(ctx, `UPDATE messages SET read = true WHERE namespace = $1 AND id = ANY($2)`,
					request.Namespace, ids); err != nil {
					return nil, fmt.Errorf("mark messages read: %w", err)
				}
			}
			messages = selected
			return ids, nil
		},
		func(ctx context.Context, tx pgx.Tx, ids []int64) ([]int64, error) {
			messages = nil
			if len(ids) == 0 {
				return ids, nil
			}
			var err error
			messages, err = selectMessagesByID(ctx, tx, request, ids)
			return ids, err
		})
	if err != nil {
		return nil, err
	}
	return messages, nil
}

func messageIDs(messages []storagev1.Message) []int64 {
	if len(messages) == 0 {
		return nil
	}
	ids := make([]int64, len(messages))
	for i, message := range messages {
		ids[i] = message.ID
	}
	return ids
}

const messageColumns = `id, from_task, to_task, parent_task, content, created_at`

// selectUnreadMessages reads a batch of a Task's inbox. The database stops
// the batch at MaxMessageBatchBytes as scanMessageBatch does, counting the
// same bytes, so it sends no content past the batch: closing the rows would
// otherwise still receive every message up to limit.
func selectUnreadMessages(
	ctx context.Context, tx pgx.Tx, namespace, taskName, parentTask string, limit int,
) ([]storagev1.Message, error) {
	rows, err := tx.Query(ctx, `WITH candidates AS (
			SELECT id, octet_length(content) + greatest(0, octet_length(namespace) + octet_length(from_task)
				+ octet_length(to_task) + octet_length(parent_task) - $5) AS size
			FROM messages
			WHERE namespace = $1 AND NOT read AND from_task <> $2 AND parent_task = $3 AND (to_task = $2 OR to_task = '*')
			ORDER BY id LIMIT $4
		), batch AS (
			SELECT id, row_number() OVER running AS position, sum(size) OVER running AS total
			FROM candidates WINDOW running AS (ORDER BY id ROWS UNBOUNDED PRECEDING)
		)
		SELECT `+messageColumns+` FROM messages JOIN batch USING (id)
		WHERE position = 1 OR total <= $6
		ORDER BY id`,
		namespace, taskName, parentTask, limit, 4*storagev1.MaxControlIdentifierBytes, storagev1.MaxMessageBatchBytes)
	if err != nil {
		return nil, fmt.Errorf("read unread messages: %w", err)
	}
	return scanMessageBatch(rows, namespace)
}

// selectMessagesByID reads the messages a consuming read of request's inbox
// returned, in ID order, leaving out any deleted since. The inbox predicate
// keeps a replay to the reader's own inbox.
func selectMessagesByID(
	ctx context.Context, tx pgx.Tx, request storagev1.ConsumeMessagesRequest, ids []int64,
) ([]storagev1.Message, error) {
	rows, err := tx.Query(ctx, `SELECT `+messageColumns+` FROM messages
		WHERE namespace = $1 AND from_task <> $2 AND parent_task = $3 AND (to_task = $2 OR to_task = '*') AND id = ANY($4)
		ORDER BY id`, request.Namespace, request.TaskName, request.ParentTask, ids)
	if err != nil {
		return nil, fmt.Errorf("read consumed messages: %w", err)
	}
	defer rows.Close()
	var messages []storagev1.Message
	for rows.Next() {
		m, err := scanMessage(rows, request.Namespace)
		if err != nil {
			return nil, err
		}
		if messages == nil {
			messages = make([]storagev1.Message, 0, initialMessageBatchCapacity)
		}
		messages = append(messages, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read consumed messages: %w", err)
	}
	return messages, nil
}

// scanMessageBatch reads an inbox selection in ID order and stops before the
// message that would take the batch past MaxMessageBatchBytes, keeping at
// least one message unless that message alone exceeds it. Identifier bytes
// beyond the four MaxControlIdentifierBytes the budget allows count against
// it, as in the SQLite engine.
func scanMessageBatch(rows pgx.Rows, namespace string) ([]storagev1.Message, error) {
	defer rows.Close()
	var messages []storagev1.Message
	var batchBytes int
	for rows.Next() {
		m, err := scanMessage(rows, namespace)
		if err != nil {
			return nil, err
		}
		rowBytes := len(m.Content)
		idBytes := len(m.Namespace) + len(m.FromTask) + len(m.ToTask) + len(m.ParentTask)
		if idBytes > 4*storagev1.MaxControlIdentifierBytes {
			rowBytes += idBytes - 4*storagev1.MaxControlIdentifierBytes
		}
		if len(messages) > 0 && batchBytes+rowBytes > storagev1.MaxMessageBatchBytes {
			break
		}
		if len(messages) == 0 && rowBytes > storagev1.MaxMessageBatchBytes {
			return nil, storagev1.TooLargeError{What: "message batch", Size: int64(rowBytes), Limit: storagev1.MaxMessageBatchBytes}
		}
		if messages == nil {
			messages = make([]storagev1.Message, 0, initialMessageBatchCapacity)
		}
		batchBytes += rowBytes
		messages = append(messages, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read messages: %w", err)
	}
	return messages, nil
}

func scanMessage(rows pgx.Rows, namespace string) (storagev1.Message, error) {
	m := storagev1.Message{Namespace: namespace}
	var createdAt string
	if err := rows.Scan(&m.ID, &m.FromTask, &m.ToTask, &m.ParentTask, &m.Content, &createdAt); err != nil {
		return storagev1.Message{}, fmt.Errorf("read a message: %w", err)
	}
	var err error
	if m.CreatedAt, err = decodeTime(createdAt); err != nil {
		return storagev1.Message{}, err
	}
	return m, nil
}

// DeleteTaskMessages implements storagev1.MessageStore: every message a Task
// sent or received.
func (s *Store) DeleteTaskMessages(ctx context.Context, namespace, taskName string) error {
	_, err := writeOperation(ctx, s, "DeleteTaskMessages", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			return noResult{}, deleteTaskData(ctx, tx, namespace, taskName,
				`DELETE FROM messages WHERE namespace = $1 AND (from_task = $2 OR to_task = $2)`, namespace, taskName)
		})
	return err
}

// DeleteParentMessages implements storagev1.MessageStore: every message
// among a parent Task's children.
func (s *Store) DeleteParentMessages(ctx context.Context, namespace, parentTask string) error {
	_, err := writeOperation(ctx, s, "DeleteParentMessages", nil,
		func(ctx context.Context, tx pgx.Tx, _ time.Time) (noResult, error) {
			return noResult{}, deleteTaskData(ctx, tx, namespace, parentTask,
				`DELETE FROM messages WHERE namespace = $1 AND parent_task = $2`, namespace, parentTask)
		})
	return err
}
