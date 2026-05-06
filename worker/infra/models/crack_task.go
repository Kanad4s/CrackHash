package models

import "github.com/google/uuid"

type CrackTask struct {
	RequestId  uuid.UUID
	Hash       string
	MaxLength  uint
	Alphabet   string
	PartNumber uint32
	PartCount  uint32
}
