package kafka

type Event struct {
	EventBytes []byte
	Commit     func() error
	InputTopic string
}
