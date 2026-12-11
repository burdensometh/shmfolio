package control

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"shmfolio/internal/observe"
	"shmfolio/internal/producer"
	"shmfolio/internal/region"
)

const Protocol = 1

const (
	Ping        = "ping"
	Status      = "status"
	Events      = "events"
	Inventory   = "inventory"
	Residency   = "residency"
	Check       = "check"
	Publish     = "publish"
	PublishMany = "publish_many"
	Rotate      = "rotate"
	Prune       = "prune"
	Sync        = "sync"
	Open        = "open"
	GroupJoin   = "group_join"
	Group       = "group"
	Heartbeat   = "heartbeat"
	Borrow      = "borrow"
	Return      = "return"
	Ack         = "ack"
	Close       = "close"
)

const FrameLimit = 32 << 20

type Request struct {
	Protocol   int            `json:"protocol,omitempty"`
	Op         string         `json:"op"`
	Subscriber string         `json:"subscriber,omitempty"`
	Group      string         `json:"group,omitempty"`
	Session    string         `json:"session,omitempty"`
	Token      string         `json:"token,omitempty"`
	Next       uint64         `json:"next,omitempty"`
	Through    uint64         `json:"through,omitempty"`
	Count      int            `json:"count,omitempty"`
	After      uint64         `json:"after,omitempty"`
	Kind       string         `json:"kind,omitempty"`
	Layout     region.Layout  `json:"layout,omitempty"`
	Batch      *region.Batch  `json:"batch,omitempty"`
	Batches    []region.Batch `json:"batches,omitempty"`
}

type Response struct {
	Protocol    int                   `json:"protocol"`
	Op          string                `json:"op"`
	Error       *producer.Problem     `json:"error,omitempty"`
	Status      *producer.Status      `json:"status,omitempty"`
	Events      *observe.EventWindow  `json:"events,omitempty"`
	Inventory   *[]region.Descriptor  `json:"inventory,omitempty"`
	Residency   *region.Residency     `json:"residency,omitempty"`
	Check       *producer.Consistency `json:"check,omitempty"`
	Page        *region.Descriptor    `json:"page,omitempty"`
	Publication *producer.Publication `json:"publication,omitempty"`
	Generation  *producer.Generation  `json:"generation,omitempty"`
	Pruned      *producer.Pruned      `json:"pruned,omitempty"`
	Sync        *producer.SyncResult  `json:"sync,omitempty"`
	Position    *producer.Position    `json:"position,omitempty"`
	Loan        *producer.Loan        `json:"loan,omitempty"`
	Group       *producer.GroupView   `json:"group,omitempty"`
}

func Decode(data []byte, destination any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		if err == nil {
			return fmt.Errorf("expected one JSON object")
		}
		return err
	}
	return nil
}

func (request Request) Validate() error {
	if request.Protocol != 0 && request.Protocol != Protocol {
		return fmt.Errorf("protocol %d is unsupported", request.Protocol)
	}
	switch request.Op {
	case Publish:
		if request.Batch == nil {
			return fmt.Errorf("publish needs a measurement batch")
		}
	case PublishMany:
		if len(request.Batches) == 0 {
			return fmt.Errorf("publish_many needs measurement batches")
		}
	case Open:
		if request.Subscriber == "" {
			return fmt.Errorf("open needs a subscriber")
		}
	case GroupJoin, Group:
		if request.Group == "" {
			return fmt.Errorf("%s needs a group name", request.Op)
		}
	case Return:
		if request.Session == "" || request.Token == "" {
			return fmt.Errorf("return needs subscriber and loan tickets")
		}
	case Heartbeat, Borrow, Ack, Close:
		if request.Session == "" {
			return fmt.Errorf("%s needs a subscriber ticket", request.Op)
		}
	case Ping, Status, Events, Inventory, Residency, Check, Rotate, Prune, Sync:
	default:
		return fmt.Errorf("unknown operation %q", request.Op)
	}
	return nil
}
