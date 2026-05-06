package models

import "github.com/google/uuid"

type DistributeTask struct {
	RequestId uuid.UUID
	Hash      string
	MaxLength int32
	Alphabet  string
}
