package ports

type LogicError struct {
	Message string
}

// NewLogicError ...
func NewLogicError(msg string) *LogicError {
	return &LogicError{Message: msg}
}
func (r *LogicError) Error() string {
	return r.Message
}

type HandlerError struct {
	Message string
}

// NewHandlerError ...
func NewHandlerError(msg string) *HandlerError {
	return &HandlerError{Message: msg}
}
func (r *HandlerError) Error() string {
	return r.Message
}
