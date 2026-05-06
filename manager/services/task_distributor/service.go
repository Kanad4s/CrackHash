package task_distributor

import (
	"context"
	"fmt"

	"github.com/Kanad4s/CrackHash/manager/infra/logger"
	"github.com/Kanad4s/CrackHash/manager/infra/models"
	"github.com/Kanad4s/CrackHash/manager/infra/mq"
)

type Service struct {
	publisher *mq.TaskPublisher
	partCount int
}

func NewService(publisher *mq.TaskPublisher, partCount int) (*Service, error) {
	if partCount <= 0 {
		return nil, fmt.Errorf("partCount must be positive, got %d", partCount)
	}
	return &Service{
		publisher: publisher,
		partCount: partCount,
	}, nil
}

func (s *Service) PartCount() int {
	return s.partCount
}

func (s *Service) DistributeTask(ctx context.Context, task models.DistributeTask) models.DistributeResult {
	logger.Log.Info("Distributing task to workers", "requestId", task.RequestId, "partCount", s.partCount)

	var pending []int32
	for i := 0; i < s.partCount; i++ {
		msg := mq.CrackTaskMessage{
			RequestId:  task.RequestId.String(),
			Hash:       task.Hash,
			MaxLength:  task.MaxLength,
			Alphabet:   task.Alphabet,
			PartNumber: int32(i),
			PartCount:  int32(s.partCount),
		}
		if err := s.publisher.Publish(ctx, msg); err != nil {
			logger.Log.Error("Error publishing task to RabbitMQ", "requestId", task.RequestId, "partNumber", i, "error", err)
			for j := i; j < s.partCount; j++ {
				pending = append(pending, int32(j))
			}
			break
		}
		logger.Log.Info("Published task to RabbitMQ", "requestId", task.RequestId, "partNumber", i)
	}

	return models.DistributeResult{PendingParts: pending}
}
