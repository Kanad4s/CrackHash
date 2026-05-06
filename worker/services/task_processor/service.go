package task_processor

import (
	"github.com/Kanad4s/CrackHash/worker/infra/hash_cracker"
	"github.com/Kanad4s/CrackHash/worker/infra/logger"
	"github.com/Kanad4s/CrackHash/worker/infra/models"
	"github.com/Kanad4s/CrackHash/worker/infra/utils"
	"github.com/Kanad4s/CrackHash/worker/infra/word_generator"
)

type Service struct{}

func NewService() *Service {
	return &Service{}
}

func (s *Service) ProcessTask(task models.CrackTask) []string {
	totalWords := utils.TotalWordCount(uint64(task.MaxLength), uint64(len(task.Alphabet)))

	// Part numbers are 0-indexed
	chunkSize := totalWords / uint64(task.PartCount)

	startIndex := chunkSize * uint64(task.PartNumber)
	stopIndex := startIndex + chunkSize

	// Add remainder if it is the last part
	if task.PartNumber == task.PartCount-1 {
		stopIndex = totalWords
	}

	logger.Log.Info("Starting task",
		"requestId", task.RequestId,
		"partNumber", task.PartNumber,
		"partCount", task.PartCount,
		"startIndex", startIndex,
		"stopIndex", stopIndex,
	)

	words := word_generator.GenWords(startIndex, stopIndex, []rune(task.Alphabet), int(task.MaxLength))
	results := hash_cracker.CrackHash(task.Hash, words)

	logger.Log.Info("Task completed",
		"requestId", task.RequestId,
		"partNumber", task.PartNumber,
		"results", results,
	)

	return results
}
