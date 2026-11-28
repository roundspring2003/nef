package processor

import (
	"sync"

	"github.com/free5gc/nef/internal/sbi/consumer"
	"github.com/free5gc/nef/internal/sbi/notifier"
	"github.com/free5gc/nef/pkg/app"
)

type nef interface {
	app.App

	Consumer() *consumer.Consumer
	Notifier() *notifier.Notifier
}

type Processor struct {
	nef
	qosMu            sync.Mutex
	qosSubscriptions map[string]*qosSubscription
}

type HandlerResponse struct {
	Status  int
	Headers map[string][]string
	Body    interface{}
}

func NewProcessor(nef nef) (*Processor, error) {
	configureAFCallbackHTTPClient(nef.Config().GetTLSVerify())
	handler := &Processor{
		nef:              nef,
		qosSubscriptions: make(map[string]*qosSubscription),
	}

	return handler, nil
}

func addLocationheader(header map[string][]string, location string) {
	locations := header["Location"]
	if locations == nil {
		header["Location"] = []string{location}
	} else {
		header["Location"] = append(locations, location)
	}
}
