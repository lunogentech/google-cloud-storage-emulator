package store

import "fmt"

// Error is an API error, renderable in both the JSON and the XML dialect.
type Error struct {
	Code         int
	Reason       string // JSON API reason
	XMLCode      string // XML API <Code>
	Message      string
	Details      string // XML API <Details>
	LocationType string
	Location     string
}

func (e *Error) Error() string { return fmt.Sprintf("%d %s: %s", e.Code, e.Reason, e.Message) }

func Invalid(format string, a ...any) *Error {
	return &Error{Code: 400, Reason: "invalid", XMLCode: "InvalidArgument", Message: fmt.Sprintf(format, a...)}
}

func Required(format string, a ...any) *Error {
	return &Error{Code: 400, Reason: "required", XMLCode: "InvalidArgument", Message: fmt.Sprintf(format, a...)}
}

func NotFound(format string, a ...any) *Error {
	return &Error{Code: 404, Reason: "notFound", XMLCode: "NotFound", Message: fmt.Sprintf(format, a...)}
}

func Conflict(xmlCode, format string, a ...any) *Error {
	return &Error{Code: 409, Reason: "conflict", XMLCode: xmlCode, Message: fmt.Sprintf(format, a...)}
}

func Forbidden(reason, format string, a ...any) *Error {
	return &Error{Code: 403, Reason: reason, XMLCode: "AccessDenied", Message: fmt.Sprintf(format, a...)}
}

func noBucket() *Error {
	return &Error{Code: 404, Reason: "notFound", XMLCode: "NoSuchBucket", Message: "The specified bucket does not exist."}
}

func noObject(bucket, name string) *Error {
	m := "No such object: " + bucket + "/" + name
	return &Error{Code: 404, Reason: "notFound", XMLCode: "NoSuchKey", Message: m, Details: m}
}

func PreconditionFailed() *Error {
	return &Error{Code: 412, Reason: "conditionNotMet", XMLCode: "PreconditionFailed", LocationType: "header", Location: "If-Match",
		Message: "At least one of the pre-conditions you specified did not hold."}
}

// NotModified is returned for failed *NotMatch conditions, on writes as well.
var NotModified = &Error{Code: 304, Reason: "notModified", XMLCode: "NotModified", Message: "Not Modified"}
