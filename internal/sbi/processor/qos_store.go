package processor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/free5gc/nef/internal/logger"
	"github.com/free5gc/openapi/models"
	"github.com/google/uuid"
)

const (
	maxQoSDeliveries = 1024
	maxQoSStateSize  = 16 << 20
)

type qosDelivery struct {
	ID             string                                         `json:"id"`
	SubscriptionID string                                         `json:"subscriptionId"`
	Destination    string                                         `json:"destination"`
	Notification   models.Nef_AsSessQoS_UserPlaneNotificationData `json:"notification"`
	DeletePCF      bool                                           `json:"deletePcf,omitempty"`
	PCFSessionID   string                                         `json:"pcfSessionId,omitempty"`
	Sequence       uint64                                         `json:"sequence"`
	Attempts       int                                            `json:"attempts"`
	NextAttempt    time.Time                                      `json:"nextAttempt"`
	InFlight       bool                                           `json:"-"`
}

type qosDiskState struct {
	Version       int                         `json:"version"`
	Subscriptions map[string]*qosSubscription `json:"subscriptions"`
	Deliveries    map[string]*qosDelivery     `json:"deliveries"`
	NextSequence  uint64                      `json:"nextSequence"`
}

func (p *Processor) loadQoSState() error {
	if p.qosStoreFile == "" {
		return nil
	}
	file, err := os.Open(p.qosStoreFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open QoS state: %w", err)
	}
	defer func() {
		if closeErr := file.Close(); closeErr != nil {
			logger.SBILog.Warnf("Close QoS state: %v", closeErr)
		}
	}()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() > maxQoSStateSize {
		return fmt.Errorf("QoS state exceeds the size limit")
	}
	var state qosDiskState
	decoder := json.NewDecoder(io.LimitReader(file, maxQoSStateSize))
	if err = decoder.Decode(&state); err != nil {
		return fmt.Errorf("decode QoS state: %w", err)
	}
	var trailing any
	if err = decoder.Decode(&trailing); err != io.EOF {
		return fmt.Errorf("QoS state contains trailing data")
	}
	if state.Version != 1 || len(state.Deliveries) > maxQoSDeliveries {
		return fmt.Errorf("unsupported or oversized QoS state")
	}
	for id, sub := range state.Subscriptions {
		if sub == nil || id == "" || sub.PCFSessionID == "" || sub.CallbackToken == "" || sub.AFID == "" {
			return fmt.Errorf("invalid persisted QoS subscription %q", id)
		}
		if err = validateQoSRequest(sub.Data); err != nil {
			return fmt.Errorf("invalid persisted QoS subscription: %w", err)
		}
		if _, err = normalizeQoSFlow(sub.Data.FlowInfo); err != nil {
			return fmt.Errorf("invalid persisted QoS filters: %w", err)
		}
		if !sub.Ready {
			p.qosResume = append(p.qosResume, id)
		}
	}
	for id, job := range state.Deliveries {
		if job == nil || job.ID != id || state.Subscriptions[job.SubscriptionID] == nil || job.Destination == "" {
			return fmt.Errorf("invalid persisted QoS delivery %q", id)
		}
		if job.Sequence > state.NextSequence {
			return fmt.Errorf("invalid QoS delivery sequence")
		}
	}
	if state.Subscriptions != nil {
		p.qosSubscriptions = state.Subscriptions
	}
	if state.Deliveries != nil {
		p.qosDeliveries = state.Deliveries
	}
	p.qosSequence = state.NextSequence
	return nil
}

// Save the committed subscriptions and outbox together before acknowledging a callback.
func (p *Processor) saveQoSStateLocked() error {
	if p.qosStoreFile == "" {
		return nil
	}
	subscriptions := make(map[string]*qosSubscription)
	for id, sub := range p.qosSubscriptions {
		if sub.PCFSessionID != "" {
			subscriptions[id] = sub
		}
	}
	state := qosDiskState{
		Version: 1, Subscriptions: subscriptions, Deliveries: p.qosDeliveries, NextSequence: p.qosSequence,
	}
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if len(data) > maxQoSStateSize {
		return fmt.Errorf("QoS state exceeds the size limit")
	}
	dir := filepath.Dir(p.qosStoreFile)
	if err = os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := directory.Close(); closeErr != nil {
			logger.SBILog.Warnf("Close QoS state directory: %v", closeErr)
		}
	}()
	file, err := os.CreateTemp(dir, ".nef-qos-*")
	if err != nil {
		return err
	}
	name := file.Name()
	defer func() {
		if removeErr := os.Remove(name); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			logger.SBILog.Warnf("Remove temporary QoS state: %v", removeErr)
		}
	}()
	if _, err = file.Write(data); err != nil {
		return errors.Join(err, file.Close())
	}
	if err = file.Sync(); err != nil {
		return errors.Join(err, file.Close())
	}
	if err = file.Close(); err != nil {
		return err
	}
	if err = os.Rename(name, p.qosStoreFile); err != nil {
		return err
	}
	// Rename has committed the snapshot; retain the corresponding in-memory state.
	if syncErr := directory.Sync(); syncErr != nil {
		logger.SBILog.Errorf("Sync committed QoS state directory: %v", syncErr)
	}
	return nil
}

func qosStorageProblem(err error) *models.ProblemDetails {
	logger.SBILog.Errorf("QoS state operation: %v", err)
	return &models.ProblemDetails{Status: 503, Title: "QoS state could not be saved"}
}

func (p *Processor) prepareQoSNotificationLocked(
	id string, sub *qosSubscription, reports []models.Nef_AsSessQoS_UserPlaneEventReport, terminate bool,
) (string, *models.ProblemDetails) {
	if len(reports) == 0 {
		return "", nil
	}
	if len(p.qosDeliveries) >= maxQoSDeliveries {
		return "", &models.ProblemDetails{Status: 503, Title: "QoS notification queue is full"}
	}
	p.qosSequence++
	job := &qosDelivery{
		ID: uuid.NewString(), SubscriptionID: id, Destination: sub.Data.NotificationDestination,
		Notification: models.Nef_AsSessQoS_UserPlaneNotificationData{Transaction: sub.Data.Self, EventReports: reports},
		PCFSessionID: sub.PCFSessionID, DeletePCF: terminate, Sequence: p.qosSequence,
	}
	p.qosDeliveries[job.ID] = job
	return job.ID, nil
}

func (p *Processor) enqueueQoSNotificationLocked(
	id string, sub *qosSubscription, reports []models.Nef_AsSessQoS_UserPlaneEventReport, terminate bool,
) (string, *models.ProblemDetails) {
	job, problem := p.prepareQoSNotificationLocked(id, sub, reports, terminate)
	if problem != nil || job == "" {
		return job, problem
	}
	if err := p.saveQoSStateLocked(); err != nil {
		delete(p.qosDeliveries, job)
		p.qosSequence--
		return "", qosStorageProblem(err)
	}
	return job, nil
}

// Deliver at least once. A crash after AF acceptance but before saving the acknowledgement
// may repeat the notification; AF consumers must tolerate duplicate events.
func (p *Processor) deliverQoSNotification(ctx context.Context, id string) {
	p.qosMu.Lock()
	job := p.qosDeliveries[id]
	if job == nil || job.InFlight || time.Now().Before(job.NextAttempt) {
		p.qosMu.Unlock()
		return
	}
	sub := p.qosSubscriptions[job.SubscriptionID]
	if sub == nil || !sub.Ready {
		p.qosMu.Unlock()
		return
	}
	blocked := false
	for _, prior := range p.qosDeliveries {
		if prior.SubscriptionID == job.SubscriptionID && prior.Sequence < job.Sequence {
			blocked = true
			break
		}
	}
	// PCF cleanup must proceed even when an older AF notification is waiting for retry.
	if blocked && !job.DeletePCF {
		p.qosMu.Unlock()
		return
	}
	job.InFlight = true
	delivery := *job
	p.qosMu.Unlock()
	var err error
	if delivery.DeletePCF {
		var status int
		var problem *models.ProblemDetails
		status, problem, err = p.Consumer().DeleteAppSession(delivery.PCFSessionID, ctx)
		if err == nil && status != 204 && status != 404 {
			err = fmt.Errorf("PCF termination cleanup status %d: %v", status, problem)
		}
		if err == nil {
			p.qosMu.Lock()
			current := p.qosDeliveries[id]
			if current == nil {
				p.qosMu.Unlock()
				return
			}
			current.DeletePCF = false
			if err = p.saveQoSStateLocked(); err != nil {
				current.DeletePCF = true
			}
			if blocked && err == nil {
				current.InFlight = false
				p.qosMu.Unlock()
				return
			}
			p.qosMu.Unlock()
		}
	}
	if err == nil {
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = postNotificationToAf(delivery.Destination, &delivery.Notification, callCtx)
		cancel()
	}
	p.qosMu.Lock()
	defer p.qosMu.Unlock()
	current := p.qosDeliveries[id]
	if current == nil {
		return
	}
	current.InFlight = false
	if err == nil {
		delete(p.qosDeliveries, id)
		if saveErr := p.saveQoSStateLocked(); saveErr == nil {
			return
		} else {
			err = saveErr
			p.qosDeliveries[id] = current
		}
	}
	current.Attempts = min(current.Attempts+1, 1000)
	current.NextAttempt = time.Now().Add(time.Second * time.Duration(1<<min(current.Attempts-1, 6)))
	if saveErr := p.saveQoSStateLocked(); saveErr != nil {
		logger.SBILog.Errorf("Save QoS retry: %v", saveErr)
	}
	logger.SBILog.Warnf("Retry QoS notification %s: %v", id, err)
}

func (p *Processor) drainQoSNotifications(ctx context.Context) {
	p.qosMu.Lock()
	var waiting []string
	for id, sub := range p.qosSubscriptions {
		if sub.ResponseSent && !sub.Ready && !sub.Updating {
			waiting = append(waiting, id)
		}
	}
	p.qosMu.Unlock()
	for _, id := range waiting {
		p.FinishQoSSubscription(ctx, id)
	}
	p.qosMu.Lock()
	var jobs []*qosDelivery
	for _, job := range p.qosDeliveries {
		jobs = append(jobs, job)
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].Sequence < jobs[j].Sequence })
	ids := make([]string, 0, len(jobs))
	for _, job := range jobs {
		ids = append(ids, job.ID)
	}
	p.qosMu.Unlock()
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		p.deliverQoSNotification(ctx, id)
	}
	p.qosMu.Lock()
	defer p.qosMu.Unlock()
	expired := make(map[string]*qosSubscription)
	for id, sub := range p.qosSubscriptions {
		if sub.TerminatedAt.IsZero() || time.Since(sub.TerminatedAt) < 24*time.Hour {
			continue
		}
		queued := false
		for _, job := range p.qosDeliveries {
			if job.SubscriptionID == id {
				queued = true
				break
			}
		}
		if !queued {
			expired[id] = sub
			delete(p.qosSubscriptions, id)
		}
	}
	if len(expired) > 0 {
		if err := p.saveQoSStateLocked(); err != nil {
			for id, sub := range expired {
				p.qosSubscriptions[id] = sub
			}
			logger.SBILog.Errorf("Prune terminated QoS subscriptions: %v", err)
		}
	}
}

func (p *Processor) StartQoSWorker(ctx context.Context, wg *sync.WaitGroup) {
	p.qosWorkerOnce.Do(func() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, id := range p.qosResume {
				p.FinishQoSSubscription(ctx, id)
			}
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				p.drainQoSNotifications(ctx)
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	})
}
