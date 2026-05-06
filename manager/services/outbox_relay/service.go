package outbox_relay

import (
	"context"
	"time"

	"github.com/Kanad4s/CrackHash/manager/infra/logger"
	"github.com/Kanad4s/CrackHash/manager/infra/mq"
	"github.com/Kanad4s/CrackHash/manager/infra/repository"
	"github.com/google/uuid"
)

type Service struct {
	repo      *repository.MongoRepository
	publisher *mq.TaskPublisher
	interval  time.Duration
	done      chan struct{}
}

func NewService(
	repo *repository.MongoRepository,
	publisher *mq.TaskPublisher,
	interval time.Duration,
) *Service {
	return &Service{
		repo:      repo,
		publisher: publisher,
		interval:  interval,
		done:      make(chan struct{}),
	}
}

func (s *Service) Start(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-s.done:
			return
		case <-ticker.C:
			s.processPendingParts(ctx)
		}
	}
}

func (s *Service) Close() {
	close(s.done)
}

func (s *Service) processPendingParts(ctx context.Context) {
	requests, err := s.repo.FindWithPendingParts()
	if err != nil {
		logger.Log.Error("Error finding requests with pending parts", "error", err)
		return
	}

	for _, req := range requests {
		requestId, parseErr := uuid.Parse(req.ID)
		if parseErr != nil {
			logger.Log.Error("Invalid request ID in pending parts scan", "id", req.ID, "error", parseErr)
			continue
		}

		for _, partNumber := range req.PendingParts {
			msg := mq.CrackTaskMessage{
				RequestId:  req.ID,
				Hash:       req.Hash,
				MaxLength:  int32(req.MaxLength),
				Alphabet:   req.Alphabet,
				PartNumber: partNumber,
				PartCount:  int32(req.PartCount),
			}

			if err := s.publisher.Publish(ctx, msg); err != nil {
				logger.Log.Error("Outbox: failed to publish pending part",
					"requestId", req.ID, "partNumber", partNumber, "error", err)
				break
			}

			logger.Log.Info("Outbox: published pending part",
				"requestId", req.ID, "partNumber", partNumber)

			if err := s.repo.RemovePendingPart(requestId, partNumber); err != nil {
				logger.Log.Error("Outbox: failed to remove pending part from DB",
					"requestId", req.ID, "partNumber", partNumber, "error", err)
			}
		}
	}
}
