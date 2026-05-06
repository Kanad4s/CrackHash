package handler

import (
	"context"

	srv "github.com/Kanad4s/CrackHash/manager/infra/gen/server"
	"github.com/Kanad4s/CrackHash/manager/infra/logger"
	"github.com/Kanad4s/CrackHash/manager/infra/models"
	"github.com/Kanad4s/CrackHash/manager/services/crack"
	"github.com/Kanad4s/CrackHash/manager/services/task_distributor"
)

type Manager struct {
	crackService    *crack.Service
	taskDistributor *task_distributor.Service
}

func NewManager(
	crackService *crack.Service,
	taskDistributor *task_distributor.Service,
) *Manager {
	return &Manager{
		crackService:    crackService,
		taskDistributor: taskDistributor,
	}
}

func (m *Manager) CrackHash(
	ctx context.Context,
	request srv.CrackHashRequestObject,
) (srv.CrackHashResponseObject, error) {
	partCount := m.taskDistributor.PartCount()
	alphabet := "abcdefghijklmnopqrstuvwxyz0123456789"

	requestId, err := m.crackService.CreateRequest(
		request.Body.Hash,
		request.Body.MaxLength,
		partCount,
		alphabet,
	)

	if err != nil {
		logger.Log.Error("Error creating crack request", "error", err)
		return srv.CrackHash400JSONResponse{
			Error:   "INTERNAL_ERROR",
			Message: "Failed to create crack request",
		}, nil
	}

	logger.Log.Info("Created crack request",
		"requestId", requestId,
		"hash", request.Body.Hash,
		"maxLength", request.Body.MaxLength,
		"partCount", partCount,
	)

	result := m.taskDistributor.DistributeTask(ctx, models.DistributeTask{
		RequestId: requestId,
		Hash:      request.Body.Hash,
		MaxLength: int32(request.Body.MaxLength),
		Alphabet:  alphabet,
	})

	if err := m.crackService.SetPendingParts(requestId, result.PendingParts); err != nil {
		logger.Log.Error("Error saving pending parts",
			"requestId", requestId, "error", err)
	}

	if len(result.PendingParts) > 0 {
		logger.Log.Warn("Some parts could not be published, queued for retry",
			"requestId", requestId,
			"pendingParts", result.PendingParts,
		)
	}

	return srv.CrackHash200JSONResponse{
		RequestId: requestId,
	}, nil
}

func (m *Manager) GetCrackStatus(
	ctx context.Context,
	request srv.GetCrackStatusRequestObject,
) (srv.GetCrackStatusResponseObject, error) {
	status, results, exists := m.crackService.GetStatus(request.Params.RequestId)

	if !exists {
		return srv.GetCrackStatus404JSONResponse{
			Error:   "NOT_FOUND",
			Message: "Request not found",
		}, nil
	}

	var data *[]string
	if status == models.ResponseStatusReady {
		data = &results
	}

	return srv.GetCrackStatus200JSONResponse{
		Status: srv.StatusResponseStatus(status),
		Data:   data,
	}, nil
}
