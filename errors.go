package trpc

import (
	"errors"
	"fmt"
	"net/http"
)

// ErrorCode represents a tRPC v11 error code key.
type ErrorCode string

const (
	CodeParseError           ErrorCode = "PARSE_ERROR"
	CodeBadRequest           ErrorCode = "BAD_REQUEST"
	CodeUnauthorized         ErrorCode = "UNAUTHORIZED"
	CodePaymentRequired      ErrorCode = "PAYMENT_REQUIRED"
	CodeForbidden            ErrorCode = "FORBIDDEN"
	CodeNotFound             ErrorCode = "NOT_FOUND"
	CodeMethodNotSupported   ErrorCode = "METHOD_NOT_SUPPORTED"
	CodeTimeout              ErrorCode = "TIMEOUT"
	CodeConflict             ErrorCode = "CONFLICT"
	CodePreconditionFailed   ErrorCode = "PRECONDITION_FAILED"
	CodePayloadTooLarge      ErrorCode = "PAYLOAD_TOO_LARGE"
	CodeUnsupportedMediaType ErrorCode = "UNSUPPORTED_MEDIA_TYPE"
	CodeUnprocessableContent ErrorCode = "UNPROCESSABLE_CONTENT"
	CodePreconditionRequired ErrorCode = "PRECONDITION_REQUIRED"
	CodeTooManyRequests      ErrorCode = "TOO_MANY_REQUESTS"
	CodeClientClosedRequest  ErrorCode = "CLIENT_CLOSED_REQUEST"
	CodeInternalServerError  ErrorCode = "INTERNAL_SERVER_ERROR"
	CodeNotImplemented       ErrorCode = "NOT_IMPLEMENTED"
	CodeBadGateway           ErrorCode = "BAD_GATEWAY"
	CodeServiceUnavailable   ErrorCode = "SERVICE_UNAVAILABLE"
	CodeGatewayTimeout       ErrorCode = "GATEWAY_TIMEOUT"
)

// JSONRPCCode returns the JSON-RPC 2.0 numeric error code for a tRPC ErrorCode.
func (c ErrorCode) JSONRPCCode() int {
	switch c {
	case CodeParseError:
		return -32700
	case CodeBadRequest:
		return -32600
	case CodeInternalServerError, CodeNotImplemented, CodeBadGateway, CodeServiceUnavailable, CodeGatewayTimeout:
		return -32603
	case CodeUnauthorized:
		return -32001
	case CodePaymentRequired:
		return -32002
	case CodeForbidden:
		return -32003
	case CodeNotFound:
		return -32004
	case CodeMethodNotSupported:
		return -32005
	case CodeTimeout:
		return -32008
	case CodeConflict:
		return -32009
	case CodePreconditionFailed:
		return -32012
	case CodePayloadTooLarge:
		return -32013
	case CodeUnsupportedMediaType:
		return -32015
	case CodeUnprocessableContent:
		return -32022
	case CodePreconditionRequired:
		return -32028
	case CodeTooManyRequests:
		return -32029
	case CodeClientClosedRequest:
		return -32099
	default:
		return -32603
	}
}

// HTTPStatus returns the HTTP status code associated with a tRPC ErrorCode.
func (c ErrorCode) HTTPStatus() int {
	switch c {
	case CodeParseError, CodeBadRequest:
		return http.StatusBadRequest
	case CodeUnauthorized:
		return http.StatusUnauthorized
	case CodePaymentRequired:
		return http.StatusPaymentRequired
	case CodeForbidden:
		return http.StatusForbidden
	case CodeNotFound:
		return http.StatusNotFound
	case CodeMethodNotSupported:
		return http.StatusMethodNotAllowed
	case CodeTimeout:
		return http.StatusRequestTimeout
	case CodeConflict:
		return http.StatusConflict
	case CodePreconditionFailed:
		return http.StatusPreconditionFailed
	case CodePayloadTooLarge:
		return http.StatusRequestEntityTooLarge
	case CodeUnsupportedMediaType:
		return http.StatusUnsupportedMediaType
	case CodeUnprocessableContent:
		return http.StatusUnprocessableEntity
	case CodePreconditionRequired:
		return http.StatusPreconditionRequired
	case CodeTooManyRequests:
		return http.StatusTooManyRequests
	case CodeClientClosedRequest:
		return 499
	case CodeInternalServerError:
		return http.StatusInternalServerError
	case CodeNotImplemented:
		return http.StatusNotImplemented
	case CodeBadGateway:
		return http.StatusBadGateway
	case CodeServiceUnavailable:
		return http.StatusServiceUnavailable
	case CodeGatewayTimeout:
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}

// Error is a structured tRPC procedure error.
type Error struct {
	Code    ErrorCode
	Message string
	Cause   error
	// Data holds optional extra fields merged into the error's `data` object
	// (for example, `zodError` or custom domain metadata).
	Data map[string]any
}

// Error implements the error interface.
func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return string(e.Code)
}

// Unwrap returns the underlying cause, if any.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// HTTPStatus returns the HTTP status code for this error.
func (e *Error) HTTPStatus() int {
	if e == nil {
		return http.StatusOK
	}
	return e.Code.HTTPStatus()
}

// WithData returns a shallow copy of e with an extra key-value pair attached to its `data` envelope.
// Shared sentinel *Error values are never mutated in place.
func (e *Error) WithData(key string, val any) *Error {
	if e == nil {
		return nil
	}
	cp := *e
	cp.Data = make(map[string]any, len(e.Data)+1)
	for k, v := range e.Data {
		cp.Data[k] = v
	}
	cp.Data[key] = val
	return &cp
}

// NewError creates a new tRPC Error with the given code and message.
func NewError(code ErrorCode, message string) *Error {
	if message == "" {
		message = string(code)
	}
	return &Error{Code: code, Message: message}
}

// Errorf creates a formatted tRPC Error.
func Errorf(code ErrorCode, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// WrapError creates a tRPC Error wrapping an underlying cause.
func WrapError(code ErrorCode, message string, cause error) *Error {
	if message == "" {
		if cause != nil {
			message = cause.Error()
		} else {
			message = string(code)
		}
	}
	return &Error{Code: code, Message: message, Cause: cause}
}

func BadRequest(message string) *Error          { return NewError(CodeBadRequest, message) }
func Unauthorized(message string) *Error        { return NewError(CodeUnauthorized, message) }
func PaymentRequired(message string) *Error     { return NewError(CodePaymentRequired, message) }
func Forbidden(message string) *Error           { return NewError(CodeForbidden, message) }
func NotFound(message string) *Error            { return NewError(CodeNotFound, message) }
func MethodNotSupported(message string) *Error  { return NewError(CodeMethodNotSupported, message) }
func Conflict(message string) *Error            { return NewError(CodeConflict, message) }
func PreconditionFailed(message string) *Error  { return NewError(CodePreconditionFailed, message) }
func UnprocessableContent(message string) *Error { return NewError(CodeUnprocessableContent, message) }
func TooManyRequests(message string) *Error     { return NewError(CodeTooManyRequests, message) }

func InternalError(message string, cause ...error) *Error {
	var c error
	if len(cause) > 0 {
		c = cause[0]
	}
	if message == "" {
		message = "Internal server error"
	}
	return &Error{Code: CodeInternalServerError, Message: message, Cause: c}
}

// AsError extracts a *Error from err, wrapping any unknown error as INTERNAL_SERVER_ERROR.
// Unknown errors receive a generic public message ("Internal server error") with the original
// error preserved in Cause for WithOnError / WithErrorFormatter hooks.
func AsError(err error) *Error {
	if err == nil {
		return nil
	}
	var te *Error
	if errors.As(err, &te) && te != nil {
		if te.Code == "" || te.Message == "" {
			cp := *te
			if cp.Code == "" {
				cp.Code = CodeInternalServerError
			}
			if cp.Message == "" {
				cp.Message = cp.Error()
			}
			return &cp
		}
		return te
	}
	return &Error{
		Code:    CodeInternalServerError,
		Message: "Internal server error",
		Cause:   err,
	}
}

// ErrorShape matches the tRPC v11 default error shape returned on the wire.
type ErrorShape struct {
	Message string         `json:"message"`
	Code    int            `json:"code"`
	Data    map[string]any `json:"data"`
}

// buildErrorShape builds the wire error shape for a tRPC Error and procedure path.
func buildErrorShape(err *Error, path string) ErrorShape {
	code := err.Code
	if code == "" {
		code = CodeInternalServerError
	}
	data := map[string]any{
		"code":       string(code),
		"httpStatus": code.HTTPStatus(),
	}
	if path != "" {
		data["path"] = path
	}
	for k, v := range err.Data {
		data[k] = v
	}
	return ErrorShape{
		Message: err.Error(),
		Code:    code.JSONRPCCode(),
		Data:    data,
	}
}
