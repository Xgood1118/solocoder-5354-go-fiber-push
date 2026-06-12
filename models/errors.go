package models

import "errors"

var (
	ErrRateLimited        = errors.New("rate limited")
	ErrContentInvalid     = errors.New("content invalid")
	ErrUserNotFound       = errors.New("user not found")
	ErrChannelUnavailable = errors.New("channel unavailable")
	ErrServerError        = errors.New("server error")
	ErrClientError        = errors.New("client error")
)

type SendError struct {
	Type    FailureType
	Cause   error
	Message string
}

func (e *SendError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return string(e.Type)
}

func (e *SendError) Unwrap() error {
	return e.Cause
}

func NewRateLimitedError(msg string) *SendError {
	return &SendError{Type: FailureTypeRateLimited, Message: msg}
}

func NewContentError(msg string) *SendError {
	return &SendError{Type: FailureTypeContentError, Message: msg}
}

func NewUserNotFoundError(msg string) *SendError {
	return &SendError{Type: FailureTypeUserNotFound, Message: msg}
}

func NewChannelUnavailableError(msg string) *SendError {
	return &SendError{Type: FailureTypeChannelUnavailable, Message: msg}
}

func NewOtherError(msg string) *SendError {
	return &SendError{Type: FailureTypeOther, Message: msg}
}

func NewServerError(statusCode int, body string) *SendError {
	return &SendError{
		Type:    FailureTypeChannelUnavailable,
		Cause:   ErrServerError,
		Message: "server error: status=" + string(rune('0'+statusCode/100)) + "xx body=" + body,
	}
}

func NewClientError(statusCode int, body string) *SendError {
	return &SendError{
		Type:    FailureTypeContentError,
		Cause:   ErrClientError,
		Message: "client error: status=" + string(rune('0'+statusCode/100)) + "xx body=" + body,
	}
}
