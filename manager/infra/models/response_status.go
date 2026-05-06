package models

type ResponseStatus string

const (
	ResponseStatusInProgress ResponseStatus = "IN_PROGRESS"
	ResponseStatusReady      ResponseStatus = "READY"
	ResponseStatusError      ResponseStatus = "ERROR"
)
