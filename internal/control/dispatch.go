package control

import "shmfolio/internal/producer"

func dispatch(store *producer.Store, request Request) Response {
	response := Response{Protocol: Protocol, Op: request.Op}
	if err := request.Validate(); err != nil {
		response.Error = &producer.Problem{Code: producer.Invalid, Message: err.Error()}
		return response
	}
	var err error
	switch CanonicalSnapshotOp(request.Op) {
	case Ping:
	case Status:
		response.Status, err = reply(store.Status())
	case Events:
		limit := request.Count
		if limit == 0 {
			limit = 100
		}
		response.Events, err = reply(store.Events(request.After, limit, request.Kind))
	case Inventory:
		response.Inventory, err = reply(store.Manifest())
	case Residency:
		response.Residency, err = reply(store.Residency())
	case Check:
		response.Check, err = reply(store.Check())
	case Publish:
		response.Page, err = reply(store.Publish(*request.Batch))
	case PublishMany:
		response.Publication, err = reply(store.PublishMany(request.Batches))
	case Rotate:
		response.Generation, err = reply(store.Rotate(request.Layout))
	case Prune:
		response.Pruned, err = reply(store.Prune(request.Through))
	case Sync:
		response.Sync, err = reply(store.Sync())
	case Open:
		response.Position, err = reply(store.Open(request.Subscriber, request.Session, request.Next))
	case Heartbeat:
		response.Position, err = reply(store.Heartbeat(request.Session))
	case Borrow:
		count := request.Count
		if count == 0 {
			count = 1
		}
		response.Loan, err = reply(store.Borrow(request.Session, count))
	case Return:
		response.Position, err = reply(store.Return(request.Session, request.Token))
	case Ack:
		response.Position, err = reply(store.Ack(request.Session, request.Through))
	case Close:
		err = store.CloseSession(request.Session)
	case snapActionOpen:
		label := request.Label
		if label == "" {
			label = request.Subscriber
		}
		var info producer.SnapshotInfo
		info, err = store.OpenSnapshotLabel(label)
		if err == nil {
			response.Snapshot = &info
			response.SnapshotOpen = &info
			response.View = &info
			response.ViewOpen = &info
		}
	case snapActionSegment:
		var segment producer.SnapshotSegment
		segment, err = store.SnapshotSegment(request.SnapshotTicket(), request.SegmentFrom(), request.SegmentCount())
		if err == nil {
			response.SnapshotSegment = &segment
			response.Segment = &segment
			response.ViewSegment = &segment
		}
	case snapActionClose:
		err = store.CloseSnapshot(request.SnapshotTicket())
	}
	if err != nil {
		response.Error = producer.AsProblem(err)
	}
	return response
}

func reply[T any](value T, err error) (*T, error) {
	if err != nil {
		return nil, err
	}
	return &value, nil
}
